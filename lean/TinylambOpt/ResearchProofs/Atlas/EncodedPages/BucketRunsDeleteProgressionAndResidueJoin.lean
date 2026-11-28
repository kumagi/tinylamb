import TinylambOpt.ResearchProofs.SharedPairs.Pair_6c0b37dc37
import TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762
import TinylambOpt.ResearchProofs.SharedPairs.Pair_70d38c3a59
import TinylambOpt.ResearchGoals.Atlas.EncodedPages
import TinylambOpt.ResearchProofs.SharedPairs.Sig_ce9ceee3cd
import TinylambOpt.ResearchProofs.SharedPairs.Sig_aa647c4694

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved

- `BucketRuns.DeleteProgression` — `∀ c mask, (((rows layout c).filter (fun r =>
  !contains mask r.1)).map Prod.snd).sum = ((layout.lanes c).map (fun a => partialSum
  a a.n - deletedSum a mask)).sum`
- `BucketRuns.ResidueJoin` — `∀ c (b : Lane), ((rows layout c).map (fun r =>
  (List.range b.n).countP (fun (i : Nat) => r.2 == b.base+b.step*(i:Int)))).sum =
  ((layout.lanes c).map (joinCount · b)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.Atlas.EncodedPages.BucketRunsDeleteProgressionAndResidueJoin
open TinylambOpt.ResearchProofs.SharedPairs.Sig_aa647c4694.V1 (countP_eq_zero_of_all_false)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_ce9ceee3cd.V1 (common_gap_dvd contains_bounds)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6c0b37dc37.V1 (contains_dvd)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762.V1 (length_filter_not width_pos)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_70d38c3a59.V2 (choose2_succ)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_70d38c3a59.V1 (beforePos_eq_min bezout_reduced_inverse bezout_spec bucket_lanePoints ceilDiv_eq contains_iff_mem countP_between_eq_sub countP_eq_sum decide_eq_of_iff filterMap_congr' filterMap_some_eq_map filter_congr_bool first_le_of_congruence first_root_dvd flatMap_congr_left flatMap_filter_length flatMap_filter_snd_sum fullChunks_eq_range lanePoints lanePoints_filter_eq lane_filter_indices_eq lane_slice_count lane_slice_sum list_sum_perm map_pair_filter mem_of_bounds_dvd partialSum_eq_sum partialSum_succ perm_length pos_lt_iff progMem progVal range_count_between range_count_lt range_filterMap_all range_sum_between reduced_coprime root_dvd rows_range_map slice_from_perm span_contains_iff squares_succ sum_map_add_int sum_map_add_nat sum_map_const_int sum_map_ite_zero sum_map_le_nat sum_map_sub sum_map_sub_nat sum_natCast_eq sum_range_succ tri_succ)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-! # Generic list and lane algebra -/







































/-! # Arithmetic progressions and their intersection -/












private theorem contains_const_iff (lo : Int) (n : Nat) (v : Int) :
    contains ⟨lo, 0, n⟩ v = true ↔ 0 < n ∧ v = lo := by
  constructor
  · intro h
    have h' : (0 < n ∧ lo ≤ v) ∧ v ≤ lo := by
      simpa [contains, lastVal] using h
    exact ⟨h'.1.1, by omega⟩
  · rintro ⟨hn, rfl⟩
    simp [contains, lastVal, hn]




private theorem period_dvd_delta (s t : Nat) (hs : 0 < s) (ht : 0 < t) (delta : Int)
    (hds : (s : Int) ∣ delta) (hdt : (t : Int) ∣ delta) :
    (((s / s.gcd t) * t : Nat) : Int) ∣ delta := by
  let g := s.gcd t
  let sa := s / g
  let tb := t / g
  have hg : 0 < g := Nat.gcd_pos_of_pos_left t hs
  have hsEq : (s : Int) = (g : Int) * (sa : Int) := by
    exact_mod_cast (Nat.mul_div_cancel' (Nat.gcd_dvd_left s t) : g * sa = s).symm
  have htEq : (t : Int) = (g : Int) * (tb : Int) := by
    exact_mod_cast (Nat.mul_div_cancel' (Nat.gcd_dvd_right s t) : g * tb = t).symm
  have hcop : sa.gcd tb = 1 := by
    simpa [sa, tb, g] using reduced_coprime s t hs ht
  rcases hbez : bezout sa tb with ⟨u, v⟩
  have hspec := bezout_spec sa tb
  rw [hbez] at hspec
  change (sa.gcd tb : Int) = (sa : Int) * u + (tb : Int) * v at hspec
  rw [hcop] at hspec
  simp only [Int.ofNat_one] at hspec
  obtain ⟨k1, hk1⟩ := hds
  obtain ⟨k2, hk2⟩ := hdt
  refine ⟨u * k2 + v * k1, ?_⟩
  push_cast
  push_cast
  grind

private theorem contains_unit_one (lo : Int) (v : Int) :
    contains ⟨lo, 1, 1⟩ v = true ↔ v = lo := by
  rw [contains_iff_mem]
  constructor
  · rintro ⟨k, hk, hv⟩
    have hk1 : k < 1 := by simpa using hk
    have hk0 : k = 0 := by omega
    subst k
    unfold progVal at hv
    simpa using hv
  · intro hv
    subst v
    refine ⟨0, ?_, ?_⟩
    · change 0 < (1 : Nat)
      decide
    · unfold progVal
      simp

private theorem contains_unit_zero (lo : Int) (v : Int) :
    contains ⟨lo, 1, 0⟩ v = true ↔ False := by
  rw [contains_iff_mem]
  constructor
  · rintro ⟨k, hk, _⟩
    have hk0 : k < 0 := by simpa using hk
    omega
  · intro h
    exact h.elim

private theorem intersection_contains (a b : Progression) (v : Int) :
    contains (intersection a b) v = true ↔ contains a v = true ∧ contains b v = true := by
  by_cases han : a.n = 0
  · cases a with
    | mk alo astep an =>
        simp at han
        subst an
        simp [intersection, contains]
  · by_cases hbn : b.n = 0
    · cases b with
      | mk blo bstep bn =>
          simp at hbn
          subst bn
          simp [intersection, contains]
    · have hanp : 0 < a.n := by omega
      have hbnp : 0 < b.n := by omega
      by_cases has : a.step = 0
      · cases a with
        | mk alo astep an =>
          simp at has han hanp
          subst astep
          have hInt : intersection ⟨alo, 0, an⟩ b =
              ⟨alo, 1, if contains b alo then 1 else 0⟩ := by
            simp [intersection, han, hbn]
          rw [hInt]
          by_cases hb : contains b alo = true
          · rw [if_pos hb]
            constructor
            · intro h
              have hvalo : v = alo := (contains_unit_one alo v).mp h
              subst v
              exact ⟨(contains_const_iff alo an alo).mpr ⟨hanp, rfl⟩, hb⟩
            · rintro ⟨ha, hbv⟩
              have hva := (contains_const_iff alo an v).mp ha
              have hvalo : v = alo := hva.2
              subst v
              exact (contains_unit_one alo alo).mpr rfl
          · rw [if_neg hb]
            constructor
            · intro h
              exact (contains_unit_zero alo v).mp h |>.elim
            · rintro ⟨ha, hbv⟩
              have hva := (contains_const_iff alo an v).mp ha
              have hvalo : v = alo := hva.2
              subst v
              exact (hb hbv).elim
      · by_cases hbs : b.step = 0
        · cases b with
          | mk blo bstep bn =>
            simp at hbs hbn hbnp
            subst bstep
            have hInt : intersection a ⟨blo, 0, bn⟩ =
                ⟨blo, 1, if contains a blo then 1 else 0⟩ := by
              simp [intersection, han, hbn, has]
            rw [hInt]
            by_cases ha' : contains a blo = true
            · rw [if_pos ha']
              constructor
              · intro h
                have hvlo : v = blo := (contains_unit_one blo v).mp h
                subst v
                exact ⟨ha', (contains_const_iff blo bn blo).mpr ⟨hbnp, rfl⟩⟩
              · rintro ⟨ha, hbv⟩
                have hvb := (contains_const_iff blo bn v).mp hbv
                have hvlo : v = blo := hvb.2
                subst v
                exact (contains_unit_one blo blo).mpr rfl
            · rw [if_neg ha']
              constructor
              · intro h
                exact (contains_unit_zero blo v).mp h |>.elim
              · rintro ⟨ha, hbv⟩
                have hvb := (contains_const_iff blo bn v).mp hbv
                have hvlo : v = blo := hvb.2
                subst v
                exact (ha' ha).elim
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
          have hgpos : 0 < a.step.gcd b.step := Nat.gcd_pos_of_pos_left b.step hasp
          have hApos : 0 < a.step / a.step.gcd b.step := Nat.div_gcd_pos_of_pos_left b.step hasp
          have hpNat : 0 < period := by
            dsimp [period]
            exact Nat.mul_pos hApos hbsp
          have hp : (0 : Int) < period := by exact_mod_cast hpNat
          have hgapdef : gap = b.lo - a.lo := rfl
          by_cases hgapmod : gap % (g : Int) = 0
          · have hgap : (g : Int) ∣ gap := Int.dvd_of_emod_eq_zero hgapmod
            have hroot := root_dvd a.step b.step hasp hbsp a.lo b.lo gap hgapdef hgap
            have hfirst : first = low + (root - low) % (period : Int) := rfl
            have hfroot := first_root_dvd low root first period hp hfirst
            have hremnon : 0 ≤ (root - low) % (period : Int) := Int.emod_nonneg _ (by omega)
            have hflow : low ≤ first := by dsimp [first]; omega
            have hpaEq : period = a.step * (b.step / g) := by
              dsimp [period]
              have hbEq : b.step = g * (b.step / g) :=
                (Nat.mul_div_cancel' (Nat.gcd_dvd_right a.step b.step)).symm
              calc
                a.step / g * b.step = a.step / g * (g * (b.step / g)) :=
                  congrArg (fun x : Nat => a.step / g * x) hbEq
                _ = (a.step / g * g) * (b.step / g) := by rw [Nat.mul_assoc]
                _ = a.step * (b.step / g) := by
                    rw [Nat.div_mul_cancel (Nat.gcd_dvd_left a.step b.step)]
            have hpbEq : period = b.step * (a.step / g) := by
              dsimp [period]
              exact Nat.mul_comm (a.step / g) b.step
            have hpa : (a.step : Int) ∣ (period : Int) := by
              refine ⟨((b.step / g : Nat) : Int), ?_⟩
              exact_mod_cast hpaEq
            have hpb : (b.step : Int) ∣ (period : Int) := by
              refine ⟨((a.step / g : Nat) : Int), ?_⟩
              exact_mod_cast hpbEq
            have hInt : intersection a b =
                ⟨first, (period : Int).toNat,
                  if first ≤ high then ((high - first) / (period : Int)).toNat + 1 else 0⟩ := by
              dsimp [intersection]
              simp [han, hbn, has, hbs, hgapmod, first, low, high, gap, period, unit, root, g]
            rw [hInt]
            refine (span_contains_iff first (period : Int) high v hp).trans ?_
            constructor
            · rintro ⟨hfirstx, hxhigh, hxfirst⟩
              have hxroot : (period : Int) ∣ v - root := by
                have heq : v - root = (v - first) + (first - root) := by omega
                rw [heq]
                exact Int.dvd_add hxfirst hfroot
              have hx1 : (a.step : Int) ∣ v - root := Int.dvd_trans hpa hxroot
              have hx2 : (b.step : Int) ∣ v - root := Int.dvd_trans hpb hxroot
              have hxalo : (a.step : Int) ∣ v - a.lo := by
                have hsum : (v - root) + (root - a.lo) = v - a.lo := by omega
                rw [← hsum]
                exact Int.dvd_add hx1 hroot.1
              have hxblo : (b.step : Int) ∣ v - b.lo := by
                have hsum : (v - root) + (root - b.lo) = v - b.lo := by omega
                rw [← hsum]
                exact Int.dvd_add hx2 hroot.2
              have hxlow : low ≤ v := by omega
              have hab := contains_bounds a v
              have hbb := contains_bounds b v
              constructor
              · exact mem_of_bounds_dvd a v hanp hasp (by omega) (by omega) hxalo
              · exact mem_of_bounds_dvd b v hbnp hbsp (by omega) (by omega) hxblo
            · rintro ⟨ha, hb⟩
              have hab := contains_bounds a v ha
              have hbb := contains_bounds b v hb
              have hxblo := contains_dvd b v hb
              have hxroot : (period : Int) ∣ v - root :=
                by
                  have hxalo' := contains_dvd a v ha
                  have hxroot_a : (a.step : Int) ∣ v - root := by
                    have hd : (a.step : Int) ∣ (v - a.lo) - (root - a.lo) :=
                      Int.dvd_sub hxalo' hroot.1
                    have heq : (v - a.lo) - (root - a.lo) = v - root := by omega
                    rw [heq] at hd
                    exact hd
                  have hxroot_b : (b.step : Int) ∣ v - root := by
                    have hd : (b.step : Int) ∣ (v - b.lo) - (root - b.lo) :=
                      Int.dvd_sub hxblo hroot.2
                    have heq : (v - b.lo) - (root - b.lo) = v - root := by omega
                    rw [heq] at hd
                    exact hd
                  simpa [period, g] using
                    period_dvd_delta a.step b.step hasp hbsp (v - root) hxroot_a hxroot_b
              have hxfirst : (period : Int) ∣ v - first := by
                have heq : v - first = (v - root) - (first - root) := by omega
                rw [heq]
                exact Int.dvd_sub hxroot hfroot
              have hlowle : low ≤ v := by
                dsimp [low]
                by_cases hba : b.lo ≤ a.lo
                · rw [Int.max_eq_left hba]
                  exact hab.1
                · rw [Int.max_eq_right (by omega)]
                  exact hbb.1
              have hfirstle : first ≤ v :=
                first_le_of_congruence low root first v (period : Int) hp rfl hlowle hxroot
              have hvhigh : v ≤ high := by
                dsimp [high]
                rw [Int.le_min]
                exact ⟨hab.2, hbb.2⟩
              exact ⟨hfirstle, hvhigh, hxfirst⟩
          · have hgapne : gap % (g : Int) ≠ 0 := by simpa using hgapmod
            have hInt : intersection a b = ⟨0, 1, 0⟩ := by
              dsimp [intersection]
              simp [han, hbn, has, hbs, hgapmod, g, gap]
            rw [hInt]
            have hc0 : contains (⟨0, 1, 0⟩ : Progression) v = true ↔ False := by
              simp [contains]
            rw [hc0]
            constructor
            · intro h
              exact h.elim
            · rintro ⟨ha, hb⟩
              have hg := common_gap_dvd a b v ha hb
              exact hgapne (Int.emod_eq_zero_of_dvd hg)

/-! ## BucketRuns: rows as a flat map of lane points -/



private theorem flatMap_sum_nat (ls : List Lane) (f : Nat × Int → Nat) :
    ((ls.flatMap lanePoints).map f).sum = (ls.map (fun a => ((lanePoints a).map f).sum)).sum := by
  induction ls with
  | nil => simp
  | cons a as ih => simp [ih, List.sum_append]

private theorem flatMap_sum_int (ls : List Lane) (f : Nat × Int → Int) :
    ((ls.flatMap lanePoints).map f).sum = (ls.map (fun a => ((lanePoints a).map f).sum)).sum := by
  induction ls with
  | nil => simp
  | cons a as ih => simp [ih, List.sum_append]

private theorem sum_range_const_nat (m c : Nat) :
    ((List.range m).map (fun _ => c)).sum = m * c := by
  induction m with
  | zero => simp
  | succ m ih => rw [show m + 1 = Nat.succ m by omega, List.range_succ,
      List.map_append, List.sum_append, ih]; simp [Nat.succ_mul]

private theorem lanePoints_const_sum (a : Lane) (c : Nat) :
    ((lanePoints a).map (fun _ => c)).sum = a.n * c := by
  simp [lanePoints, List.map_map, Function.comp_def, sum_range_const_nat]

private theorem countP_const (n : Nat) (p : Prop) [Decidable p] :
    (List.range n).countP (fun _ => decide p) = if p then n else 0 := by
  induction n with
  | zero => simp
  | succ n ih => by_cases h : p <;> simp [h, ih]


private theorem countP_eq_one_of_unique {α : Type} (l : List α) (p : α → Bool)
    (hnd : l.Nodup)
    (huniq : ∀ x ∈ l, p x = true → ∀ y ∈ l, p y = true → x = y) :
    l.countP p = if ∃ x ∈ l, p x = true then 1 else 0 := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      have hxnot : x ∉ xs := (List.nodup_cons.mp hnd).1
      have hndxs : xs.Nodup := (List.nodup_cons.mp hnd).2
      by_cases hx : p x = true
      · have hnone : ∀ y ∈ xs, p y = false := by
          intro y hy
          cases hpy : p y with
          | false => rfl
          | true =>
              have heq : y = x := huniq y (by simp [hy]) hpy x (by simp) hx
              subst y
              exact (hxnot hy).elim
        have hxcount : xs.countP p = 0 := countP_eq_zero_of_all_false xs p hnone
        have hex : ∃ y, y ∈ x :: xs ∧ p y = true := ⟨x, by simp, hx⟩
        simp [hx, hxcount, hex]
      · have ih' := ih hndxs (fun a ha hap b hb hbp => huniq a (by simp [ha]) hap b (by simp [hb]) hbp)
        by_cases hex : ∃ y ∈ xs, p y = true
        · have hex' : ∃ y ∈ x :: xs, p y = true := by
            obtain ⟨y, hy, hpy⟩ := hex
            exact ⟨y, by simp [hy], hpy⟩
          simp [hx, ih', hex, hex']
        · have hex' : ¬ ∃ y ∈ x :: xs, p y = true := by
            rintro ⟨y, hy, hpy⟩
            rcases List.mem_cons.mp hy with rfl | hy
            · exact hx hpy
            · exact hex ⟨y, hy, hpy⟩
          simp [hx, ih', hex, hex']

private theorem val_eq_of_step_ne_zero (b : Lane) (i j : Nat)
    (hb : b.step ≠ 0) (h : b.base + b.step * (i : Int) = b.base + b.step * (j : Int)) : i = j := by
  have hm : b.step * (i : Int) = b.step * (j : Int) := Int.add_left_cancel h
  have hc : (i : Int) = (j : Int) := (Int.mul_eq_mul_left_iff hb).mp hm
  exact_mod_cast hc

private theorem contains_values_lane (b : Lane) (v : Int) :
    contains (values b) v = true ↔ ∃ k, k < b.n ∧ b.base + b.step * (k : Int) = v := by
  rw [contains_iff_mem]
  constructor
  · rintro ⟨k, hk, hv⟩
    unfold progVal at hv
    change k < b.n at hk
    by_cases hneg : b.step < 0
    · have hstep : (((values b).step : Nat) : Int) = -b.step := by
        change ((b.step.natAbs : Nat) : Int) = -b.step
        rw [← Int.natAbs_neg b.step]
        exact Int.natAbs_of_nonneg (by omega)
      have hlo : (values b).lo = b.base + ((b.n - 1 : Nat) : Int) * b.step := by
        simp [values, hneg]
      rw [hstep, hlo] at hv
      have hkle : k ≤ b.n - 1 := by omega
      have hcast : (((b.n - 1 - k : Nat)) : Int) = ((b.n - 1 : Nat) : Int) - (k : Int) := by
        rw [Int.natCast_sub hkle]
      refine ⟨b.n - 1 - k, by omega, ?_⟩
      rw [hv, hcast, Int.mul_sub]
      grind
    · have hstep : (((values b).step : Nat) : Int) = b.step := by
        change ((b.step.natAbs : Nat) : Int) = b.step
        exact Int.natAbs_of_nonneg (by omega)
      have hlo : (values b).lo = b.base := by
        simp [values, hneg]
      rw [hstep, hlo] at hv
      refine ⟨k, hk, ?_⟩
      rw [hv, Int.mul_comm]
  · rintro ⟨k, hk, hv⟩
    by_cases hneg : b.step < 0
    · have hkle : k ≤ b.n - 1 := by omega
      have hcast : (((b.n - 1 - k : Nat)) : Int) = ((b.n - 1 : Nat) : Int) - (k : Int) := by
        rw [Int.natCast_sub hkle]
      refine ⟨b.n - 1 - k, ?_, ?_⟩
      · have htmp : b.n - 1 - k = b.n - (k + 1) := by omega
        rw [htmp]
        exact Nat.sub_lt (by omega) (by omega)
      unfold progVal
      have hstep : (((values b).step : Nat) : Int) = -b.step := by
        change ((b.step.natAbs : Nat) : Int) = -b.step
        rw [← Int.natAbs_neg b.step]
        exact Int.natAbs_of_nonneg (by omega)
      have hlo : (values b).lo = b.base + ((b.n - 1 : Nat) : Int) * b.step := by
        simp [values, hneg]
      rw [hstep, hlo, hcast]
      rw [← hv, Int.sub_mul]
      grind
    · refine ⟨k, hk, ?_⟩
      unfold progVal
      have hstep : (((values b).step : Nat) : Int) = b.step := by
        change ((b.step.natAbs : Nat) : Int) = b.step
        exact Int.natAbs_of_nonneg (by omega)
      have hlo : (values b).lo = b.base := by
        simp [values, hneg]
      rw [hstep, hlo]
      rw [← hv, Int.mul_comm]

private theorem lane_residue (a : Lane) (ha0 : a.step = 0) (b : Lane) :
    ((lanePoints a).map (fun r =>
      (List.range b.n).countP (fun i : Nat => r.2 == b.base + b.step * (i : Int)))).sum =
      joinCount a b := by
  let cnt := (List.range b.n).countP (fun i : Nat => a.base == b.base + b.step * (i : Int))
  have hL : ((lanePoints a).map (fun r =>
      (List.range b.n).countP (fun i : Nat => r.2 == b.base + b.step * (i : Int)))).sum =
      ((lanePoints a).map (fun _ => cnt)).sum := by
    apply congrArg List.sum
    apply List.map_congr_left
    intro r hr
    rcases List.mem_map.mp hr with ⟨i, hi, rfl⟩
    simp [lanePoints, ha0, cnt]
  rw [hL]
  rw [lanePoints_const_sum]
  by_cases han : a.n = 0
  · simp [joinCount, han, ha0, values]
  · by_cases hbn : b.n = 0
    · simp [joinCount, intersection, hbn, ha0, cnt, values]
    · have hanp : 0 < a.n := by omega
      have hcn : contains (values b) a.base = true ↔
          ∃ k, k < b.n ∧ b.base + b.step * (k : Int) = a.base := contains_values_lane b a.base
      by_cases hc : contains (values b) a.base = true
      · have hex : ∃ k, k < b.n ∧ b.base + b.step * (k : Int) = a.base := hcn.mp hc
        have hcnt : cnt = if b.step = 0 then b.n else 1 := by
          by_cases hb0 : b.step = 0
          · have hv : a.base = b.base := by
              obtain ⟨k, hk, hkval⟩ := hex
              simpa [hb0] using hkval.symm
            simp [cnt, hb0, hv, countP_const]
          · have huniq : ∀ x ∈ List.range b.n,
                (a.base == b.base + b.step * (x : Int)) = true →
                ∀ y ∈ List.range b.n, (a.base == b.base + b.step * (y : Int)) = true → x = y := by
              intro x hx hpx y hy hpy
              have hx' : b.base + b.step * (x : Int) = a.base :=
                (beq_iff_eq.mp hpx).symm
              have hy' : b.base + b.step * (y : Int) = a.base :=
                (beq_iff_eq.mp hpy).symm
              exact val_eq_of_step_ne_zero b x y hb0 (hx'.trans hy'.symm)
            have hex' : ∃ x ∈ List.range b.n,
                (a.base == b.base + b.step * (x : Int)) = true := by
              obtain ⟨k, hk, hkv⟩ := hex
              refine ⟨k, List.mem_range.mpr hk, ?_⟩
              simpa [hkv]
            change (List.range b.n).countP
                (fun x : Nat => a.base == b.base + b.step * (x : Int)) =
              (if b.step = 0 then b.n else 1)
            have hexNat : ∃ x, x < b.n ∧ a.base = b.base + b.step * (x : Int) := by
              obtain ⟨x, hxmem, hxeq⟩ := hex'
              exact ⟨x, List.mem_range.mp hxmem, beq_iff_eq.mp hxeq⟩
            rw [countP_eq_one_of_unique _ _ List.nodup_range huniq]
            simp [hex', hexNat, hb0]
        have hinter : (intersection (values a) (values b)).n = 1 := by
          have hi : (intersection (values a) (values b)).n =
              (if contains (values b) a.base then 1 else 0) := by
            simp [intersection, han, hbn, ha0, values]
            rfl
          rw [hi]
          simp [hc]
        simp [joinCount, han, hbn, ha0, hinter, hcnt]
      · have hcnt : cnt = 0 := by
          dsimp [cnt]
          change (List.range b.n).countP
              (fun i : Nat => a.base == b.base + b.step * (i : Int)) = 0
          have hfalse : ∀ i ∈ List.range b.n,
              (a.base == b.base + b.step * (i : Int)) = false := by
            intro i hi
            apply Bool.eq_false_of_ne_true
            intro heq
            have hval : b.base + b.step * (i : Int) = a.base := (beq_iff_eq.mp heq).symm
            exact hc (hcn.mpr ⟨i, List.mem_range.mp hi, hval⟩)
          exact countP_eq_zero_of_all_false (List.range b.n)
            (fun i : Nat => a.base == b.base + b.step * (i : Int)) hfalse
        have hinter : (intersection (values a) (values b)).n = 0 := by
          have hi : (intersection (values a) (values b)).n =
              (if contains (values b) a.base then 1 else 0) := by
            simp [intersection, han, hbn, ha0, values]
            rfl
          rw [hi]
          simp [hc]
        simp [joinCount, han, hbn, ha0, hinter, hcnt]

/-! ## BucketRuns rows and ResidueJoin -/

open TinylambOpt.ResearchGoals.Atlas.EncodedPages.BucketRuns




private theorem rows_lanes (c : Config) :
    rows layout c = (layout.lanes c).flatMap lanePoints := by
  have hp : 0 < width c := width_pos c
  rw [rows_range_map layout c (fun i => c.base + c.step * ((i / width c : Nat) : Int)) (by
    intro i _
    rfl)]
  simp only [layout, List.flatMap_map, bucket_lanePoints]
  let w := width c
  let q := c.n / w
  let r := c.n % w
  have hnr : q * w + r = c.n := by
    have hd := Nat.div_add_mod c.n w
    change w * (c.n / w) + c.n % w = c.n at hd
    rw [Nat.mul_comm] at hd
    simpa [q, r] using hd
  have hceil : (c.n + w - 1) / w = q + if r = 0 then 0 else 1 := by
    have hr : r < w := Nat.mod_lt c.n hp
    by_cases hz : r = 0
    · rw [if_pos hz]
      have hn : c.n = q * w := by omega
      rw [hn, Nat.div_eq_of_lt_le (k := q) (n := w) (m := q * w + w - 1)
        (by omega) (by rw [Nat.add_mul, Nat.one_mul]; omega)]
      rfl
    · rw [if_neg hz]
      have hrew : c.n + w - 1 = q * w + (r + w - 1) := by omega
      have hone : (r + w - 1) / w = 1 :=
        Nat.div_eq_of_lt_le (by omega) (by omega)
      rw [hrew, Nat.mul_comm q w, Nat.mul_add_div hp q (r + w - 1), hone]
  have hchunks : (List.range (q + if r = 0 then 0 else 1)).flatMap
      (fun j => (List.range (min c.n ((j + 1) * w) - j * w)).map (fun i => j * w + i)) =
      List.range c.n := by
    by_cases hz : r = 0
    · rw [if_pos hz]
      simp only [Nat.add_zero]
      have hn : c.n = q * w := by omega
      rw [hn]
      have hprefix : (List.range q).flatMap
          (fun j => (List.range (min (q * w) ((j + 1) * w) - j * w)).map (fun i => j * w + i)) =
          (List.range q).flatMap (fun j => (List.range w).map (fun i => j * w + i)) := by
        apply flatMap_congr_left
        intro j hj
        apply congrArg (fun m => (List.range m).map (fun i => j * w + i))
        have hjq : j < q := List.mem_range.mp hj
        have hmin : min (q * w) ((j + 1) * w) = (j + 1) * w := by
          apply Nat.min_eq_right
          simpa [Nat.mul_comm] using Nat.mul_le_mul_right w (show j + 1 ≤ q by omega)
        rw [hmin, Nat.add_mul, Nat.one_mul]
        exact Nat.add_sub_cancel_left (j * w) w
      rw [hprefix]
      exact fullChunks_eq_range q w
    · rw [if_neg hz]
      have hrw : r < w := by dsimp [r]; exact Nat.mod_lt c.n hp
      rw [show q + 1 = Nat.succ q by omega, List.range_succ, List.flatMap_append,
        List.flatMap_cons, List.flatMap_nil]
      have hprefix : (List.range q).flatMap
          (fun j => (List.range (min c.n ((j + 1) * w) - j * w)).map (fun i => j * w + i)) =
          (List.range q).flatMap (fun j => (List.range w).map (fun i => j * w + i)) := by
        apply flatMap_congr_left
        intro j hj
        apply congrArg (fun m => (List.range m).map (fun i => j * w + i))
        have hjq : j < q := List.mem_range.mp hj
        have hmin : min c.n ((j + 1) * w) = (j + 1) * w := by
          apply Nat.min_eq_right
          have hmul := Nat.mul_le_mul_right w (show j + 1 ≤ q by omega)
          omega
        rw [hmin, Nat.add_mul, Nat.one_mul]
        exact Nat.add_sub_cancel_left (j * w) w
      rw [hprefix, fullChunks_eq_range]
      have hlast : min c.n ((q + 1) * w) - q * w = r := by
        rw [show c.n = q * w + r from hnr.symm]
        have hle : q * w + r ≤ (q + 1) * w := by
          calc
            q * w + r ≤ q * w + w := Nat.add_le_add_left (Nat.le_of_lt hrw) (q * w)
            _ = (q + 1) * w := by rw [Nat.add_mul, Nat.one_mul]
        rw [Nat.min_eq_left hle]
        exact Nat.add_sub_cancel_left (q * w) r
      rw [hlast, ← hnr, List.range_add, List.append_nil]
  change (List.range c.n).map (fun i => (i, c.base + c.step * ((i / w : Nat) : Int))) =
    (List.range ((c.n + w - 1) / w)).flatMap
      (fun j => (List.range (min c.n ((j + 1) * w) - j * w)).map
        (fun i => (j * w + i, c.base + c.step * (j : Int))))
  have hpair :
      (List.range ((c.n + w - 1) / w)).flatMap
        (fun j => (List.range (min c.n ((j + 1) * w) - j * w)).map
          (fun i => (j * w + i, c.base + c.step * (j : Int)))) =
      ((List.range ((c.n + w - 1) / w)).flatMap
        (fun j => (List.range (min c.n ((j + 1) * w) - j * w)).map (fun i => j * w + i))).map
          (fun p => (p, c.base + c.step * ((p / w : Nat) : Int))) := by
    rw [List.map_flatMap]
    apply flatMap_congr_left
    intro j hj
    rw [List.map_map]
    apply List.map_congr_left
    intro i hi
    have hilen : i < min c.n ((j + 1) * w) - j * w := List.mem_range.mp hi
    have hminle : min c.n ((j + 1) * w) ≤ (j + 1) * w := Nat.min_le_right _ _
    have hsub : min c.n ((j + 1) * w) - j * w ≤ (j + 1) * w - j * w :=
      Nat.sub_le_sub_right hminle _
    have heq : (j + 1) * w - j * w = w := by
      rw [Nat.add_mul, Nat.one_mul]
      exact Nat.add_sub_cancel_left (j * w) w
    have hiw : i < w := by omega
    have hdiv : (j * w + i) / w = j := by
      rw [Nat.add_comm (j * w) i, Nat.mul_comm j w, Nat.add_mul_div_left i j hp,
        Nat.div_eq_of_lt hiw, Nat.zero_add]
    change (j * w + i, c.base + c.step * (j : Int)) =
      (j * w + i, c.base + c.step * (((j * w + i) / w : Nat) : Int))
    rw [hdiv]
  rw [hpair, hceil, hchunks]

theorem sound_ResidueJoin : BucketRuns.ResidueJoin.Goal := by
  intro c b
  rw [rows_lanes c]
  rw [flatMap_sum_nat]
  simp only [layout]
  apply congrArg List.sum
  apply List.map_congr_left
  intro a ha
  have ha0 : a.step = 0 := by
    simp [layout] at ha
    rcases ha with ⟨j, hj, rfl⟩
    simp [span, lane]
  exact lane_residue a ha0 b

/-! ## Counting an intersection of a unit progression -/

private theorem nodup_filter_bool {α : Type} (l : List α) (p : α → Bool) (h : l.Nodup) :
    (l.filter p).Nodup := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      simp at h ⊢
      by_cases hp : p x = true <;> simp [hp, h.1, ih h.2]

private theorem nodup_map_inj {α β : Type} (l : List α) (f : α → β) (h : l.Nodup)
    (hinj : ∀ x ∈ l, ∀ y ∈ l, f x = f y → x = y) : (l.map f).Nodup := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      have hxnot : x ∉ xs := (List.nodup_cons.mp h).1
      have hndxs : xs.Nodup := (List.nodup_cons.mp h).2
      have ih' := ih hndxs (fun y hy z hz heq => hinj y (by simp [hy]) z (by simp [hz]) heq)
      constructor
      · intro y hy heq
        rcases List.mem_map.mp hy with ⟨z, hz, hzf⟩
        have hzx : z = x := hinj z (by simp [hz]) x (by simp) (hzf.trans heq.symm)
        exact hxnot (by simpa [hzx] using hz)
      · exact ih'

private theorem intersection_count_unit (s n : Nat) (b : Progression) :
    let a : Progression := ⟨(s : Int), 1, n⟩
    (List.range n).countP (fun i : Nat => contains b ((s : Int) + (i : Int))) =
      (intersection a b).n := by
  dsimp only
  let a : Progression := ⟨(s : Int), 1, n⟩
  let r := intersection a b
  rw [List.countP_eq_length_filter]
  by_cases hn : n = 0
  · subst n
    simp [a, intersection, contains]
  · by_cases hbn : b.n = 0
    · simp [a, intersection, hbn, contains]
    · have hnp : 0 < n := by omega
      have hbnp : 0 < b.n := by omega
      by_cases hb0 : b.step = 0
      · have hInt : r = ⟨b.lo, 1, if contains a b.lo then 1 else 0⟩ := by
          dsimp [r, a, intersection]
          simp [hn, hbn, hb0]
        change ((List.range n).filter (fun i : Nat => contains b ((s : Int) + (i : Int)))).length = r.n
        rw [hInt]
        simp only [Progression.n]
        have hfilterEq : (List.range n).filter (fun i : Nat => contains b ((s : Int) + (i : Int))) =
            (List.range n).filter (fun i : Nat => (b.lo == (s : Int) + (i : Int))) := by
          apply filter_congr_bool
          intro i hi
          cases hb : b with
          | mk blo bst bn =>
            have hbst : bst = 0 := by simpa [hb] using hb0
            subst bst
            have hbnpos : 0 < bn := by simpa [hb] using hbnp
            simp [hb, contains, lastVal, hbnpos]
            by_cases hle : blo ≤ (s : Int) + (i : Int)
            · by_cases hge : (s : Int) + (i : Int) ≤ blo
              · have heq : blo = (s : Int) + (i : Int) := by omega
                simp [hle, hge, heq, hbnpos]
              · have hne : blo ≠ (s : Int) + (i : Int) := by omega
                simp [hle, hge, beq_eq_false_iff_ne.mpr hne]
            · have hne : blo ≠ (s : Int) + (i : Int) := by omega
              simp [hle, beq_eq_false_iff_ne.mpr hne]
        rw [hfilterEq]
        by_cases hc : contains a b.lo = true
        · rw [if_pos hc]
          have huniq : ∀ x ∈ List.range n,
                (b.lo == (s : Int) + (x : Int)) = true →
                ∀ y ∈ List.range n, (b.lo == (s : Int) + (y : Int)) = true → x = y := by
              intro x hx hpx y hy hpy
              exact_mod_cast (Int.add_left_cancel ((beq_iff_eq.mp hpx).symm.trans (beq_iff_eq.mp hpy)))
          have hex : ∃ x, x ∈ List.range n ∧ (b.lo == (s : Int) + (x : Int)) = true := by
            obtain ⟨k, hk, hkv⟩ := (contains_iff_mem a b.lo).mp hc
            unfold progVal at hkv
            dsimp [a] at hkv
            have hkv' : b.lo = (s : Int) + (k : Int) := by simpa using hkv
            refine ⟨k, List.mem_range.mpr hk, ?_⟩
            exact beq_iff_eq.mpr hkv'
          rw [show ((List.range n).filter (fun i : Nat => b.lo == (s : Int) + (i : Int))).length =
              (List.range n).countP (fun i : Nat => b.lo == (s : Int) + (i : Int)) by
            exact (List.countP_eq_length_filter (p := fun i : Nat => b.lo == (s : Int) + (i : Int))
              (l := List.range n)).symm]
          have hexNat : ∃ x, x < n ∧ b.lo = (s : Int) + (x : Int) := by
            obtain ⟨x, hx, hxeq⟩ := hex
            exact ⟨x, List.mem_range.mp hx, beq_iff_eq.mp hxeq⟩
          rw [countP_eq_one_of_unique _ _ List.nodup_range huniq]
          simp [hex, hexNat]
        · rw [if_neg hc]
          have hfalse : ∀ i ∈ List.range n, (b.lo == (s : Int) + (i : Int)) = false := by
            intro i hi
            apply Bool.eq_false_of_ne_true
            intro heq
            exact hc ((contains_iff_mem a b.lo).mpr ⟨i, List.mem_range.mp hi, by
              unfold progVal
              dsimp [a]
              simpa using (beq_iff_eq.mp heq)⟩)
          rw [show ((List.range n).filter (fun i : Nat => b.lo == (s : Int) + (i : Int))).length =
              (List.range n).countP (fun i : Nat => b.lo == (s : Int) + (i : Int)) by
            exact (List.countP_eq_length_filter (p := fun i : Nat => b.lo == (s : Int) + (i : Int))
              (l := List.range n)).symm]
          exact congrArg id (countP_eq_zero_of_all_false (List.range n)
            (fun i : Nat => b.lo == (s : Int) + (i : Int)) hfalse)
      · have hbsp : 0 < b.step := Nat.pos_of_ne_zero hb0
        have hrstep_eq : r.step = b.step := by
          dsimp [r, a, intersection]
          simp [hn, hbn, hb0]
        have hrstep : 0 < r.step := by
          rw [hrstep_eq]
          exact hbsp
        let idx : Nat → Nat := fun k => ((r.lo + (k : Int) * (r.step : Int) - (s : Int))).toNat
        have hidx_nonneg : ∀ k < r.n, 0 ≤ r.lo + (k : Int) * (r.step : Int) - (s : Int) := by
          intro k hk
          have hv : contains r (r.lo + (k : Int) * (r.step : Int)) := by
            apply (contains_iff_mem r _).mpr
            exact ⟨k, hk, rfl⟩
          have hva := (intersection_contains a b _).mp hv |>.1
          have hbnd := contains_bounds a _ hva
          dsimp [a] at hbnd
          omega
        have hidx_eq : ∀ k < r.n, (idx k : Int) = r.lo + (k : Int) * (r.step : Int) - (s : Int) := by
          intro k hk
          dsimp [idx]
          exact Int.toNat_of_nonneg (hidx_nonneg k hk)
        have hidx_lt : ∀ k < r.n, idx k < n := by
          intro k hk
          have hv : contains r (r.lo + (k : Int) * (r.step : Int)) := by
            apply (contains_iff_mem r _).mpr
            exact ⟨k, hk, rfl⟩
          have hva := (intersection_contains a b _).mp hv |>.1
          obtain ⟨i, hi, hival⟩ := (contains_iff_mem a _).mp hva
          unfold progVal at hival
          dsimp [a] at hival
          have hil : (i : Int) = (idx k : Int) := by
            rw [hidx_eq k hk]
            omega
          have hilNat : i = idx k := by exact_mod_cast hil
          rw [← hilNat]
          exact hi
        have hidx_inj : ∀ k1 < r.n, ∀ k2 < r.n, idx k1 = idx k2 → k1 = k2 := by
          intro k1 hk1 k2 hk2 heq
          have h1 := hidx_eq k1 hk1
          have h2 := hidx_eq k2 hk2
          have hmul : (k1 : Int) * (r.step : Int) = (k2 : Int) * (r.step : Int) := by omega
          have hrne : (r.step : Int) ≠ 0 := by omega
          have hc : (k1 : Int) = (k2 : Int) := (Int.mul_eq_mul_right_iff hrne).mp hmul
          exact_mod_cast hc
        have hmapnd : ((List.range r.n).map idx).Nodup := by
          exact nodup_map_inj (List.range r.n) idx List.nodup_range
            (fun x hx y hy heq => hidx_inj x (List.mem_range.mp hx) y (List.mem_range.mp hy) heq)
        have hfilternd : ((List.range n).filter (fun i : Nat => contains b ((s : Int) + (i : Int)))).Nodup :=
          nodup_filter_bool (List.range n) (fun i : Nat => contains b ((s : Int) + (i : Int))) List.nodup_range
        have hmem : ∀ i : Nat,
            i ∈ (List.range n).filter (fun i : Nat => contains b ((s : Int) + (i : Int))) ↔
            i ∈ (List.range r.n).map idx := by
          intro i
          constructor
          · intro hi
            have hi' := List.mem_filter.mp hi
            have hia : contains a ((s : Int) + (i : Int)) := by
              apply (contains_iff_mem a _).mpr
              exact ⟨i, List.mem_range.mp hi'.1, by unfold progVal; dsimp [a]; simp⟩
            have hir : contains r ((s : Int) + (i : Int)) :=
              (intersection_contains a b _).mpr ⟨hia, hi'.2⟩
            obtain ⟨k, hk, hkv⟩ := (contains_iff_mem r _).mp hir
            unfold progVal at hkv
            have hieqInt : (i : Int) = (idx k : Int) := by
              rw [hidx_eq k hk]
              omega
            have hieq : i = idx k := by exact_mod_cast hieqInt
            rw [List.mem_map]
            exact ⟨k, List.mem_range.mpr hk, hieq.symm⟩
          · intro hi
            obtain ⟨k, hk, hik⟩ := List.mem_map.mp hi
            have hklt : k < r.n := List.mem_range.mp hk
            have hv : contains r (r.lo + (k : Int) * (r.step : Int)) := by
              apply (contains_iff_mem r _).mpr
              exact ⟨k, hklt, rfl⟩
            have hbnd := (intersection_contains a b _).mp hv |>.2
            rw [List.mem_filter]
            refine ⟨List.mem_range.mpr (by rw [← hik]; exact hidx_lt k hklt), ?_⟩
            have hikInt : (idx k : Int) = (i : Int) := by exact_mod_cast hik
            have hival : (s : Int) + (i : Int) = r.lo + (k : Int) * (r.step : Int) := by
              rw [← hikInt]
              rw [hidx_eq k hklt]
              omega
            rwa [hival]
        have hperm : ((List.range n).filter (fun i : Nat => contains b ((s : Int) + (i : Int)))).Perm
            ((List.range r.n).map idx) :=
          (List.perm_ext_iff_of_nodup hfilternd hmapnd).mpr hmem
        rw [hperm.length_eq]
        simp only [List.length_map, List.length_range]
        rfl

/-! ## DeleteProgression -/


private theorem filter_map_const_snd (l : List (Nat × Int)) (v : Int) (p : Nat × Int → Bool)
    (h : ∀ r ∈ l, r.2 = v) :
    (((l.filter p).map Prod.snd).sum) = (((l.filter p).length : Nat) : Int) * v := by
  induction l with
  | nil => simp
  | cons r rs ih =>
      by_cases hp : p r = true
      · simp [hp, h r (by simp), ih (fun x hx => h x (by simp [hx]))]
        push_cast
        rw [Int.add_mul, Int.one_mul]
        omega
      · simp [hp, ih (fun x hx => h x (by simp [hx]))]

private theorem lane_filter_snd_sum (a : Lane) (ha0 : a.step = 0) (p : Nat × Int → Bool) :
    (((lanePoints a).filter p).map Prod.snd).sum =
      (((lanePoints a).filter p).length : Int) * a.base := by
  apply filter_map_const_snd
  intro r hr
  rcases List.mem_map.mp hr with ⟨i, hi, rfl⟩
  simp [lanePoints, ha0]

private theorem lane_filter_count (a : Lane) (hastride : a.stride = 1) (mask : Progression) :
    ((lanePoints a).filter (fun r => contains mask r.1)).length =
      (intersection (positions a) mask).n := by
  unfold lanePoints
  change (((List.range a.n).map (fun i => (a.start + i * a.stride, a.base + (i : Int) * a.step))).filter
      (fun r => (fun x : Nat => contains mask x) r.1)).length = _
  rw [show ((List.range a.n).map (fun i => (a.start + i * a.stride, a.base + (i : Int) * a.step))).filter
        (fun r => (fun x : Nat => contains mask x) r.1) =
      ((List.range a.n).filter (fun i : Nat => contains mask (a.start + i * a.stride))).map
        (fun i => (a.start + i * a.stride, a.base + (i : Int) * a.step)) by
    exact map_pair_filter (List.range a.n) (fun i => a.start + i * a.stride)
      (fun i => a.base + (i : Int) * a.step) (fun x : Nat => contains mask x)]
  simp only [List.length_map]
  rw [← List.countP_eq_length_filter]
  rw [hastride]
  have hp : positions a = ⟨(a.start : Int), 1, a.n⟩ := by
    unfold positions
    rw [hastride]
  rw [hp]
  simpa using (intersection_count_unit a.start a.n mask)

private theorem lane_delete (a : Lane) (ha0 : a.step = 0) (hastride : a.stride = 1)
    (mask : Progression) :
    (((lanePoints a).filter (fun r => !contains mask r.1)).map Prod.snd).sum =
      partialSum a a.n - deletedSum a mask := by
  rw [lane_filter_snd_sum a ha0]
  rw [length_filter_not]
  have hlp : (lanePoints a).length = a.n := by simp [lanePoints]
  rw [hlp]
  let ov := (intersection (positions a) mask).n
  have hov : ((lanePoints a).filter (fun r => contains mask r.1)).length = ov :=
    lane_filter_count a hastride mask
  rw [hov]
  have hovle : ov ≤ a.n := by
    change ov ≤ a.n
    rw [← hov]
    exact Nat.le_trans (List.length_filter_le (fun r : Nat × Int => contains mask r.1) (lanePoints a))
      (by rw [hlp]; omega)
  have hcast : (((a.n - ov : Nat) : Int)) = (a.n : Int) - (ov : Int) := by
    omega
  rw [hcast]
  have hpartial : partialSum a a.n = (a.n : Int) * a.base := by
    simp [partialSum, ha0]
  have hdel : deletedSum a mask = (ov : Int) * a.base := by
    dsimp [ov]
    simp [deletedSum, firstAt, slopeAt, ha0]
  rw [hpartial, hdel]
  rw [Int.sub_mul]

theorem sound_DeleteProgression : BucketRuns.DeleteProgression.Goal := by
  intro c mask
  rw [rows_lanes c]
  rw [flatMap_filter_snd_sum]
  apply congrArg List.sum
  apply List.map_congr_left
  intro a ha
  have ha0 : a.step = 0 := by
    simp [layout] at ha
    rcases ha with ⟨j, hj, rfl⟩
    simp [span, lane]
  have hastride : a.stride = 1 := by
    simp [layout] at ha
    rcases ha with ⟨j, hj, rfl⟩
    simp [span, lane]
  exact lane_delete a ha0 hastride mask

/-! ## AlignedProduct -/

private theorem intersection_index_perm (s n : Nat) (b : Progression) (hbpos : 0 < b.step) :
  let a : Progression := ⟨(s : Int), 1, n⟩
  let r := intersection a b
  let idx := fun k : Nat => (r.lo + (k : Int) * (r.step : Int) - (s : Int)).toNat
  ((List.range n).filter (fun i : Nat => contains b ((s : Int) + (i : Int)))).Perm
    ((List.range r.n).map idx) := by
  dsimp only
  let a : Progression := ⟨(s : Int), 1, n⟩
  let r := intersection a b
  let idx : Nat → Nat := fun k => (r.lo + (k : Int) * (r.step : Int) - (s : Int)).toNat
  by_cases hn : n = 0
  · subst n
    simp [a, r, idx, intersection, contains]
  · by_cases hbn : b.n = 0
    · simp [a, r, idx, intersection, hbn, contains]
    · have hnp : 0 < n := by omega
      have hbnp : 0 < b.n := by omega
      have hb0 : ¬ b.step = 0 := by omega
      have hbsp : 0 < b.step := hbpos
      have hrstep_eq : r.step = b.step := by
        dsimp [r, a, intersection]
        simp [hn, hbn, hb0]
      have hrstep : 0 < r.step := by
        rw [hrstep_eq]
        exact hbsp
      let idx : Nat → Nat := fun k => ((r.lo + (k : Int) * (r.step : Int) - (s : Int))).toNat
      have hidx_nonneg : ∀ k < r.n, 0 ≤ r.lo + (k : Int) * (r.step : Int) - (s : Int) := by
        intro k hk
        have hv : contains r (r.lo + (k : Int) * (r.step : Int)) := by
          apply (contains_iff_mem r _).mpr
          exact ⟨k, hk, rfl⟩
        have hva := (intersection_contains a b _).mp hv |>.1
        have hbnd := contains_bounds a _ hva
        dsimp [a] at hbnd
        omega
      have hidx_eq : ∀ k < r.n, (idx k : Int) = r.lo + (k : Int) * (r.step : Int) - (s : Int) := by
        intro k hk
        dsimp [idx]
        exact Int.toNat_of_nonneg (hidx_nonneg k hk)
      have hidx_lt : ∀ k < r.n, idx k < n := by
        intro k hk
        have hv : contains r (r.lo + (k : Int) * (r.step : Int)) := by
          apply (contains_iff_mem r _).mpr
          exact ⟨k, hk, rfl⟩
        have hva := (intersection_contains a b _).mp hv |>.1
        obtain ⟨i, hi, hival⟩ := (contains_iff_mem a _).mp hva
        unfold progVal at hival
        dsimp [a] at hival
        have hil : (i : Int) = (idx k : Int) := by
          rw [hidx_eq k hk]
          omega
        have hilNat : i = idx k := by exact_mod_cast hil
        rw [← hilNat]
        exact hi
      have hidx_inj : ∀ k1 < r.n, ∀ k2 < r.n, idx k1 = idx k2 → k1 = k2 := by
        intro k1 hk1 k2 hk2 heq
        have h1 := hidx_eq k1 hk1
        have h2 := hidx_eq k2 hk2
        have hmul : (k1 : Int) * (r.step : Int) = (k2 : Int) * (r.step : Int) := by omega
        have hrne : (r.step : Int) ≠ 0 := by omega
        have hc : (k1 : Int) = (k2 : Int) := (Int.mul_eq_mul_right_iff hrne).mp hmul
        exact_mod_cast hc
      have hmapnd : ((List.range r.n).map idx).Nodup := by
        exact nodup_map_inj (List.range r.n) idx List.nodup_range
          (fun x hx y hy heq => hidx_inj x (List.mem_range.mp hx) y (List.mem_range.mp hy) heq)
      have hfilternd : ((List.range n).filter (fun i : Nat => contains b ((s : Int) + (i : Int)))).Nodup :=
        nodup_filter_bool (List.range n) (fun i : Nat => contains b ((s : Int) + (i : Int))) List.nodup_range
      have hmem : ∀ i : Nat,
          i ∈ (List.range n).filter (fun i : Nat => contains b ((s : Int) + (i : Int))) ↔
          i ∈ (List.range r.n).map idx := by
        intro i
        constructor
        · intro hi
          have hi' := List.mem_filter.mp hi
          have hia : contains a ((s : Int) + (i : Int)) := by
            apply (contains_iff_mem a _).mpr
            exact ⟨i, List.mem_range.mp hi'.1, by unfold progVal; dsimp [a]; simp⟩
          have hir : contains r ((s : Int) + (i : Int)) :=
            (intersection_contains a b _).mpr ⟨hia, hi'.2⟩
          obtain ⟨k, hk, hkv⟩ := (contains_iff_mem r _).mp hir
          unfold progVal at hkv
          have hieqInt : (i : Int) = (idx k : Int) := by
            rw [hidx_eq k hk]
            omega
          have hieq : i = idx k := by exact_mod_cast hieqInt
          rw [List.mem_map]
          exact ⟨k, List.mem_range.mpr hk, hieq.symm⟩
        · intro hi
          obtain ⟨k, hk, hik⟩ := List.mem_map.mp hi
          have hklt : k < r.n := List.mem_range.mp hk
          have hv : contains r (r.lo + (k : Int) * (r.step : Int)) := by
            apply (contains_iff_mem r _).mpr
            exact ⟨k, hklt, rfl⟩
          have hbnd := (intersection_contains a b _).mp hv |>.2
          rw [List.mem_filter]
          refine ⟨List.mem_range.mpr (by rw [← hik]; exact hidx_lt k hklt), ?_⟩
          have hikInt : (idx k : Int) = (i : Int) := by exact_mod_cast hik
          have hival : (s : Int) + (i : Int) = r.lo + (k : Int) * (r.step : Int) := by
            rw [← hikInt]
            rw [hidx_eq k hklt]
            omega
          rwa [hival]
      have hperm : ((List.range n).filter (fun i : Nat => contains b ((s : Int) + (i : Int)))).Perm
          ((List.range r.n).map idx) :=
        (List.perm_ext_iff_of_nodup hfilternd hmapnd).mpr hmem
      exact hperm

private theorem sum_map_eq_zero {α : Type} (l : List α) (f : α → Int)
    (h : ∀ x ∈ l, f x = 0) : (l.map f).sum = 0 := by
  induction l with
  | nil => simp
  | cons x xs ih => simp [h x (by simp), ih (fun y hy => h y (by simp [hy]))]

private theorem sum_eq_single_nat (n i0 : Nat) (hi0 : i0 < n) (f : Nat → Int)
    (hzero : ∀ i < n, i ≠ i0 → f i = 0) :
    ((List.range n).map f).sum = f i0 := by
  induction n with
  | zero => omega
  | succ n ih =>
      rw [List.range_succ, List.map_append, List.sum_append]
      by_cases heq : n = i0
      · subst n
        rw [show ((List.range i0).map f).sum = 0 from
          sum_map_eq_zero (List.range i0) f (by
            intro i hi
            have hilt : i < i0 := List.mem_range.mp hi
            exact hzero i (by omega) (by omega))]
        simp
      · have hi0n : i0 < n := by omega
        rw [ih hi0n (fun i hi hne => hzero i (by omega) hne)]
        simp [heq, hzero n (by omega) heq]

private theorem aligned_intersection_facts (a b : Lane) (hastride : a.stride = 1)
    (hbspos : 0 < b.stride) (hrn : (intersection (positions a) (positions b)).n ≠ 0) :
    let r := intersection (positions a) (positions b)
    r.step = b.stride ∧ (b.stride : Int) ∣ r.lo - (b.start : Int) := by
  dsimp only
  let r := intersection (positions a) (positions b)
  have han : (positions a).n ≠ 0 := by
    intro h
    have : r.n = 0 := by simp [r, intersection, h]
    exact hrn this
  have hbn : (positions b).n ≠ 0 := by
    intro h
    have : r.n = 0 := by simp [r, intersection, h]
    exact hrn this
  have hrstep : r.step = b.stride := by
    dsimp [positions] at han hbn
    dsimp [r, positions, intersection]
    have hg : (1 : Nat).gcd b.stride = 1 := Nat.gcd_one_left b.stride
    have hbne : b.stride ≠ 0 := by omega
    simp_all [han, hbn, hastride, hbspos, hbne, hg]
  have hrpos : 0 < r.n := Nat.pos_of_ne_zero hrn
  have hcontains : contains r r.lo = true := by
    apply (contains_iff_mem r r.lo).mpr
    refine ⟨0, hrpos, ?_⟩
    unfold progVal
    simp
  have hbcont : contains (positions b) r.lo = true :=
    (intersection_contains (positions a) (positions b) r.lo).mp hcontains |>.2
  have hdiv := contains_dvd (positions b) r.lo hbcont
  dsimp [positions] at hdiv
  exact ⟨hrstep, hdiv⟩
