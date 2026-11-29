import TinylambOpt.ResearchProofs.SharedPairs.Pair_85b6bd523a
import TinylambOpt.ResearchProofs.SharedPairs.Pair_b4d844b2d6
import TinylambOpt.ResearchProofs.SharedPairs.Pair_70d38c3a59
import TinylambOpt.ResearchGoals.Atlas.EncodedPages
import TinylambOpt.ResearchProofs.SharedPairs.Sig_dac858c25c

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved

- `AlternatingSign.ResidueJoin` — `∀ c (b : Lane), ((rows layout c).map (fun r =>
  (List.range b.n).countP (fun (i : Nat) => r.2 == b.base+b.step*(i:Int)))).sum =
  ((layout.lanes c).map (joinCount · b)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.EncodedPages.AlternatingSignResidueJoin
open TinylambOpt.ResearchProofs.SharedPairs.Sig_dac858c25c.V1 (altTerm)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_85b6bd523a.V1 (contains_bounds contains_dvd intersection_contains)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b4d844b2d6.V1 (common_gap_dvd)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_70d38c3a59.V2 (lanePoints)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_70d38c3a59.V1 (bezout_reduced_inverse bezout_spec contains_const_iff contains_iff_mem contains_iff_progVals contains_one_iff contains_span_iff contains_span_nat_iff countP_eq_laneValue countP_eq_laneValue_const countP_eq_sum_nat count_eq_one_of_nodup_mem first_le_of_congruence first_root_dvd lanePoints_nodup laneVals laneVals_perm_progVals lcm_dvd_of_dvd mem_lanePoints mem_of_bounds_dvd nodup_map_of_injective perm_of_nodup_mem perm_sum_nat progMem progVal progVals progVals_nodup reduced_coprime reverse_range_perm root_dvd span_contains_iff sum_nat_mul_indicator)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.AlternatingSign

/-! ## Progression algebra, CRT intersection and counting common values
(locally copied from the verified sibling proof files `PeriodicPatch_Remaining`
and `SegmentedSlope_Remaining`). -/





























private theorem intersection_step_pos (p q : Progression) : 0 < (intersection p q).step := by
  unfold intersection
  dsimp only
  split
  · simp
  next h1 =>
    split
    · simp
    next h2 =>
      split
      · simp
      next h3 =>
        split
        · simp
        next h4 =>
          have hps : 0 < p.step := Nat.pos_of_ne_zero (by simpa using h2)
          have hqs : 0 < q.step := Nat.pos_of_ne_zero (by simpa using h3)
          have hg : 0 < p.step.gcd q.step := Nat.gcd_pos_of_pos_left q.step hps
          have hdiv : 0 < p.step / p.step.gcd q.step :=
            Nat.div_pos (Nat.le_of_dvd hps (Nat.gcd_dvd_left p.step q.step)) hg
          exact Nat.mul_pos hdiv hqs

private theorem countP_contains_prog (p q : Progression) :
    (progVals p).countP (fun v => contains q v) =
      (intersection p q).n * (if p.step == 0 then p.n else 1) := by
  by_cases hpn : p.n = 0
  · simp [progVals, hpn, intersection, contains]
  by_cases hqn : q.n = 0
  · simp [progVals, hqn, intersection, contains]
  by_cases hps0 : p.step = 0
  · have hvals : progVals p = (List.range p.n).map (fun _ : Nat => p.lo) := by
      unfold progVals
      apply List.map_congr_left
      intro i hi
      simp [hps0]
    have hcnt : ((List.range p.n).map (fun _ : Nat => p.lo)).countP (fun v => contains q v) =
        if contains q p.lo then p.n else 0 := by
      induction p.n with
      | zero => simp
      | succ n ih =>
          rw [show n + 1 = Nat.succ n by omega, List.range_succ, List.map_append,
            List.countP_append]
          by_cases hc : contains q p.lo <;> simp [hc, ih]
    have hinteq : intersection p q = ⟨p.lo, 1, if contains q p.lo then 1 else 0⟩ := by
      unfold intersection
      simp [hpn, hqn, hps0]
    rw [hvals, hcnt, hinteq]
    by_cases hc : contains q p.lo <;> simp [hc, hps0, Nat.mul_comm]
  · have hps : 0 < p.step := Nat.pos_of_ne_zero hps0
    let r := intersection p q
    have hrstep : 0 < r.step := by dsimp [r]; exact intersection_step_pos p q
    have hvalsnodup : (progVals p).Nodup := progVals_nodup p hps
    have hrnodup : (progVals r).Nodup := progVals_nodup r hrstep
    have hfilternodup : ((progVals p).filter (fun v => contains q v)).Nodup :=
      hvalsnodup.filter (fun v => contains q v)
    have hperm : List.Perm ((progVals p).filter (fun v => contains q v)) (progVals r) :=
      perm_of_nodup_mem _ _ hfilternodup hrnodup (by
        intro v
        rw [List.mem_filter]
        rw [← contains_iff_progVals p v]
        rw [← contains_iff_progVals r v]
        simpa [r] using (intersection_contains p q v).symm)
    change (progVals p).countP (fun v => contains q v) = r.n * (if p.step == 0 then p.n else 1)
    rw [List.countP_eq_length_filter, hperm.length_eq]
    simp [progVals, hps0]

/-! ## Lane values versus progression values -/






private theorem countP_contains_lane (a : Lane) (q : Progression) :
    (laneVals a).countP (fun v => contains q v) =
      (intersection (values a) q).n * (if a.step == 0 then a.n else 1) := by
  rw [(laneVals_perm_progVals a).countP_eq (fun v => contains q v)]
  have hvstep : ((values a).step == 0) = (a.step == 0) := by
    unfold values
    by_cases h0 : a.step = 0
    · simp [h0]
    · have hn : a.step.natAbs ≠ 0 := by
        intro hn0
        exact h0 (Int.natAbs_eq_zero.mp hn0)
      rw [beq_eq_false_iff_ne.mpr hn, beq_eq_false_iff_ne.mpr h0]
  have hvnum : (values a).n = a.n := rfl
  simpa [hvstep, hvnum] using countP_contains_prog (values a) q



private theorem lane_join_count (a b : Lane) :
    ((laneVals a).map (fun v =>
      (List.range b.n).countP (fun i : Nat => v == b.base + b.step * (i : Int)))).sum =
      joinCount a b := by
  have hcnt := countP_contains_lane a (values b)
  unfold joinCount
  by_cases hbz : b.step = 0
  · have hrep : ∀ v : Int,
        (List.range b.n).countP (fun i : Nat => v == b.base + b.step * (i : Int)) =
          b.n * (if contains (values b) v then 1 else 0) := by
      intro v
      rw [countP_eq_laneValue_const b hbz v]
      by_cases hc : contains (values b) v <;> simp [hc]
    rw [show ((laneVals a).map (fun v =>
      (List.range b.n).countP (fun i : Nat => v == b.base + b.step * (i : Int)))).sum =
      ((laneVals a).map (fun v => b.n * (if contains (values b) v then 1 else 0))).sum by
      apply congrArg List.sum
      apply List.map_congr_left
      intro v hv
      exact hrep v]
    rw [sum_nat_mul_indicator]
    rw [hcnt]
    simp [hbz]
    ac_rfl
  · have hrep : ∀ v : Int,
        (List.range b.n).countP (fun i : Nat => v == b.base + b.step * (i : Int)) =
          if contains (values b) v then 1 else 0 := countP_eq_laneValue b hbz
    rw [show ((laneVals a).map (fun v =>
      (List.range b.n).countP (fun i : Nat => v == b.base + b.step * (i : Int)))).sum =
      (laneVals a).countP (fun v => contains (values b) v) by
      rw [countP_eq_sum_nat]
      apply congrArg List.sum
      apply List.map_congr_left
      intro v hv
      rw [hrep v]]
    rw [hcnt]
    simp [hbz]

/-! ## The alternating-sign page as two lanes -/


private theorem rows_alt (c : Config) :
    rows layout c = (List.range c.n).map (fun i => (i, altTerm c i)) := by
  unfold rows
  simp [layout, altTerm]




private theorem altTerm_even (c : Config) (i : Nat) (hi : i % 2 = 0) :
    altTerm c i = c.base + c.step * (i : Int) := by
  have hb : i % 2 == 0 := by simpa [hi]
  simp [altTerm, hb]

private theorem altTerm_odd (c : Config) (i : Nat) (hi : i % 2 = 1) :
    altTerm c i = -(c.base + c.step * (i : Int)) := by
  have hb : ¬ i % 2 == 0 := by
    rw [beq_iff_eq]
    omega
  simp [altTerm, hb]

private theorem even_or_odd (i : Nat) : i % 2 = 0 ∨ i % 2 = 1 := by
  have h := Nat.mod_lt i (by omega : 0 < 2)
  omega

private theorem alt_rows_perm (c : Config) :
    (rows layout c).Perm ((layout.lanes c).flatMap lanePoints) := by
  let a0 := lane c.n 0 2 c.base (2 * c.step)
  let a1 := lane c.n 1 2 (-(c.base + c.step)) (-2 * c.step)
  have hlanes : layout.lanes c = [a0, a1] := by rfl
  have ha0n : a0.n = (c.n + 1) / 2 := by dsimp [a0, lane]
  have ha1n : a1.n = c.n / 2 := by
    dsimp [a1, lane]
    by_cases h : c.n = 0
    · simp [h]
    · have hcn : c.n - 1 + 1 = c.n := by omega
      rw [hcn]
  rw [rows_alt c, hlanes]
  simp [List.flatMap_cons]
  have hleft : ((List.range c.n).map (fun i => (i, altTerm c i))).Nodup := by
    apply nodup_map_of_injective
    · intro i hi j hj h
      exact congrArg Prod.fst h
    · exact List.nodup_range
  have hdisj : ∀ x : Nat × Int, x ∈ lanePoints a0 → ∀ y : Nat × Int, y ∈ lanePoints a1 → x ≠ y := by
    intro x hx0 y hx1 heqxy
    rcases (mem_lanePoints a0 x).mp hx0 with ⟨q, hq, hqx⟩
    rcases (mem_lanePoints a1 y).mp hx1 with ⟨r, hr, hry⟩
    have heq : (a0.start + q * a0.stride, a0.base + (q : Int) * a0.step) =
        (a1.start + r * a1.stride, a1.base + (r : Int) * a1.step) := hqx.symm.trans (heqxy.trans hry)
    have hfst := congrArg Prod.fst heq
    have hq' : q * 2 < c.n := by
      rw [ha0n] at hq
      have hh := (Nat.lt_div_iff_mul_lt (by omega : 0 < 2)).mp hq
      omega
    have hr' : r * 2 < c.n - 1 := by
      rw [ha1n] at hr
      exact (Nat.lt_div_iff_mul_lt (by omega : 0 < 2)).mp hr
    dsimp [a0, lane, a1, lane] at hfst
    omega
  have hright : (lanePoints a0 ++ lanePoints a1).Nodup := by
    have h0 := lanePoints_nodup a0 (by dsimp [a0, lane]; omega)
    have h1 := lanePoints_nodup a1 (by dsimp [a1, lane]; omega)
    exact List.nodup_append.mpr ⟨h0, h1, hdisj⟩
  apply (List.perm_ext_iff_of_nodup hleft hright).mpr
  intro x
  constructor
  · intro hx
    rcases List.mem_map.mp hx with ⟨i, hi, rfl⟩
    have hin : i < c.n := List.mem_range.mp hi
    rcases even_or_odd i with he | ho
    · apply List.mem_append.mpr
      left
      apply (mem_lanePoints a0 _).mpr
      refine ⟨i / 2, ?_, ?_⟩
      · rw [ha0n]
        apply (Nat.lt_div_iff_mul_lt (by omega : 0 < 2)).mpr
        have hd := Nat.div_add_mod i 2
        omega
      · apply Prod.ext
        · dsimp [a0, lane]
          have hd := Nat.div_add_mod i 2
          omega
        · rw [altTerm_even c i he]
          dsimp [a0, lane]
          have hd := Nat.div_add_mod i 2
          have hcast : ((i / 2 : Nat) : Int) * 2 = (i : Int) := by exact_mod_cast (show (i / 2) * 2 = i by omega)
          grind
    · apply List.mem_append.mpr
      right
      apply (mem_lanePoints a1 _).mpr
      refine ⟨i / 2, ?_, ?_⟩
      · rw [ha1n]
        apply (Nat.lt_div_iff_mul_lt (by omega : 0 < 2)).mpr
        have hd := Nat.div_add_mod i 2
        omega
      · apply Prod.ext
        · dsimp [a1, lane]
          have hd := Nat.div_add_mod i 2
          omega
        · rw [altTerm_odd c i ho]
          dsimp [a1, lane]
          have hd := Nat.div_add_mod i 2
          have hcast : ((i / 2 : Nat) : Int) * 2 + 1 = (i : Int) := by exact_mod_cast (show (i / 2) * 2 + 1 = i by omega)
          grind
  · intro hx
    rcases List.mem_append.mp hx with hx | hx
    · rcases (mem_lanePoints a0 _).mp hx with ⟨q, hq, hqx⟩
      apply List.mem_map.mpr
      refine ⟨2 * q, ?_, ?_⟩
      · rw [ha0n] at hq
        have hqle : q + 1 ≤ (c.n + 1) / 2 := Nat.succ_le_of_lt hq
        have hmul : 2 * ((c.n + 1) / 2) ≤ c.n + 1 := by
          have := Nat.div_mul_le_self (c.n + 1) 2
          omega
        have hle : 2 * (q + 1) ≤ c.n + 1 := Nat.le_trans (Nat.mul_le_mul_left 2 hqle) hmul
        have hle' : 2 * q + 1 ≤ c.n := by omega
        exact List.mem_range.mpr (Nat.lt_of_succ_le hle') 
      · rw [hqx]
        apply Prod.ext
        · dsimp [a0, lane]
          omega
        · rw [altTerm_even]
          · dsimp [a0, lane]
            grind
          · omega
    · rcases (mem_lanePoints a1 _).mp hx with ⟨q, hq, hqx⟩
      apply List.mem_map.mpr
      refine ⟨2 * q + 1, ?_, ?_⟩
      · rw [ha1n] at hq
        have hqle : q + 1 ≤ c.n / 2 := Nat.succ_le_of_lt hq
        have hmul : 2 * (c.n / 2) ≤ c.n := by
          have := Nat.div_mul_le_self c.n 2
          omega
        have hle : 2 * (q + 1) ≤ c.n := Nat.le_trans (Nat.mul_le_mul_left 2 hqle) hmul
        have hle' : 2 * q + 2 ≤ c.n := by omega
        exact List.mem_range.mpr (Nat.lt_of_succ_le hle') 
      · rw [hqx]
        apply Prod.ext
        · dsimp [a1, lane]
          omega
        · rw [altTerm_odd]
          · dsimp [a1, lane]
            grind
          · omega

private theorem lanePoints_count_sum (a b : Lane) :
    ((lanePoints a).map (fun r : Nat × Int =>
      (List.range b.n).countP (fun i : Nat => r.2 == b.base + b.step * (i : Int)))).sum =
      joinCount a b := by
  unfold lanePoints
  rw [List.map_map]
  change ((List.range a.n).map ((fun v : Int =>
    (List.range b.n).countP (fun i : Nat => v == b.base + b.step * (i : Int))) ∘
      (fun q : Nat => a.base + (q : Int) * a.step))).sum = joinCount a b
  have h := lane_join_count a b
  unfold laneVals at h
  simpa [Function.comp_apply, Int.mul_comm] using h

private theorem flatMap_lanePoints_count_sum (ls : List Lane) (b : Lane) :
    ((ls.flatMap lanePoints).map (fun r : Nat × Int =>
      (List.range b.n).countP (fun i : Nat => r.2 == b.base + b.step * (i : Int)))).sum =
      (ls.map (fun a => joinCount a b)).sum := by
  induction ls with
  | nil => simp
  | cons a as ih => simp [List.map_append, List.sum_append, ih, lanePoints_count_sum]


theorem sound_ResidueJoin :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.AlternatingSign.ResidueJoin.Goal := by
  intro c b
  have hp := (alt_rows_perm c).map (fun r : Nat × Int =>
    (List.range b.n).countP (fun i : Nat => r.2 == b.base + b.step * (i : Int)))
  rw [perm_sum_nat hp]
  exact flatMap_lanePoints_count_sum (layout.lanes c) b

end TinylambOpt.ResearchProofs.Atlas.EncodedPages.AlternatingSignResidueJoin
