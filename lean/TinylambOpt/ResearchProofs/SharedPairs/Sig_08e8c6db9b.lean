import TinylambOpt.ResearchGoals.Atlas.EncodedPages

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_08e8c6db9b
open TinylambOpt.ResearchGoals.Atlas.EncodedPages

namespace V1
def lanePoints (a : Lane) : List (Nat × Int) :=
  (List.range a.n).map (fun i : Nat => (a.start + i * a.stride, a.base + (i : Int) * a.step))

def progVal (a : Progression) (k : Nat) : Int := a.lo + (k : Int) * a.step

def progMem (a : Progression) (v : Int) : Prop :=
  ∃ k, k < a.n ∧ v = progVal a k

def progList (p : Progression) : List Int := (List.range p.n).map (progVal p)

theorem choose2_succ (k : Nat) :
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

theorem squares_succ (k : Nat) :
    squares (k + 1) = squares k + (k : Nat) * k := by
  unfold squares
  have hkm1 : k + 1 - 1 = k := by omega
  rw [hkm1]
  have h2 : 2 * (k + 1) - 1 = 2 * k + 1 := by omega
  rw [h2]
  have hp : (k + 1) * k * (2 * k + 1) = k * (k - 1) * (2 * k - 1) + 6 * (k * k) := by
    by_cases hk : k = 0
    · simp [hk]
    · obtain ⟨m, rfl⟩ := Nat.exists_eq_succ_of_ne_zero hk
      have hm : m + 1 - 1 = m := by omega
      have h2m : 2 * (m + 1) - 1 = 2 * m + 1 := by omega
      rw [hm, h2m]
      change (m + 1 + 1) * (m + 1) * (2 * (m + 1) + 1) =
        (m + 1) * m * (2 * m + 1) + 6 * ((m + 1) * (m + 1))
      grind
  rw [hp, Nat.add_mul_div_left _ _ (by decide : 0 < 6)]
  simp [Int.natCast_add, Int.natCast_mul]

theorem sum_squares_eq (k : Nat) :
    ((List.range k).map (fun i : Nat => (i : Int) * (i : Int))).sum = (squares k : Int) := by
  induction k with
  | zero => simp [squares]
  | succ k ih =>
      rw [List.range_succ, List.map_append, List.sum_append, ih, squares_succ]
      simp [Int.natCast_add, Int.natCast_mul]

theorem tri_succ (k : Nat) : tri (k + 1) = tri k + (k : Int) := by
  dsimp [tri]
  rw [choose2_succ]
  simp [Int.natCast_add]

theorem partialSum_succ (a : Lane) (k : Nat) :
    partialSum a (k + 1) = partialSum a k + (a.base + (k : Int) * a.step) := by
  rw [partialSum, partialSum, tri_succ]
  simp [Int.natCast_add, Int.add_mul]
  omega

theorem contains_iff_mem (a : Progression) (v : Int) :
    contains a v = true ↔ progMem a v := by
  unfold contains lastVal progMem progVal
  constructor
  · intro h
    have h' : 0 < a.n ∧ a.lo ≤ v ∧ v ≤ a.lo + ((a.n - 1 : Nat) : Int) * a.step ∧
        (a.step == 0 || (v - a.lo) % (a.step : Int) == 0) = true := by
      simpa only [Bool.and_eq_true, decide_eq_true_eq, and_assoc] using h
    rcases h' with ⟨hn, hlo, hhi, hmod⟩
    by_cases hs : a.step == 0
    · have hs' : a.step = 0 := Nat.eq_of_beq_eq_true hs
      refine ⟨0, hn, ?_⟩
      simp only [hs', Int.mul_zero, Int.add_zero] at hhi hlo ⊢
      omega
    · have hs' : a.step ≠ 0 := by simpa using hs
      have hpos : (0 : Int) < a.step := by exact_mod_cast Nat.pos_of_ne_zero hs'
      have hmod' : (v - a.lo) % (a.step : Int) = 0 := by
        simpa [hs] using hmod
      let q := (v - a.lo) / a.step
      have hqmul : a.step * q = v - a.lo := by
        simpa only [Int.mul_comm] using Int.ediv_mul_cancel_of_emod_eq_zero hmod'
      have hqmul' : q * a.step = v - a.lo := by simpa only [Int.mul_comm] using hqmul
      have hqnon : 0 ≤ q := Int.nonneg_of_mul_nonneg_right (by omega) hpos
      have hqle : q ≤ (a.n - 1 : Nat) := by
        apply Int.le_of_mul_le_mul_left (b := q) (c := (a.n - 1 : Nat)) _ hpos
        change a.step * ((v - a.lo) / a.step) ≤ a.step * (a.n - 1 : Nat)
        have hh : a.step * ((v - a.lo) / a.step) = v - a.lo := by
          simpa only [Int.mul_comm] using Int.ediv_mul_cancel_of_emod_eq_zero hmod'
        rw [hh]
        have hh2 := Int.sub_le_sub_right hhi a.lo
        have hcancel : a.lo + ((a.n - 1 : Nat) : Int) * a.step - a.lo =
            ((a.n - 1 : Nat) : Int) * a.step := by omega
        rw [hcancel] at hh2
        simpa only [Int.mul_comm] using hh2
      have hqnat : q.toNat < a.n := by
        have hle : q.toNat ≤ a.n - 1 := (Int.toNat_le (m := q) (n := a.n - 1)).mpr hqle
        omega
      refine ⟨q.toNat, hqnat, ?_⟩
      rw [Int.toNat_of_nonneg hqnon]
      symm
      calc
        a.lo + q * a.step = a.lo + (v - a.lo) := congrArg (fun x : Int => a.lo + x) hqmul'
        _ = v := by omega
  · rintro ⟨k, hk, rfl⟩
    change (decide (0 < a.n) && decide (a.lo ≤ a.lo + (k : Int) * a.step) &&
      decide (a.lo + (k : Int) * a.step ≤ a.lo + ((a.n - 1 : Nat) : Int) * a.step) &&
      (a.step == 0 || (a.lo + (k : Int) * a.step - a.lo) % (a.step : Int) == 0)) = true
    have hsub : a.lo + (k : Int) * a.step - a.lo = (k : Int) * a.step := by omega
    rw [hsub]
    by_cases hs : a.step = 0
    · simp [hs]
      omega
    · have hpos : (0 : Int) < a.step := by exact_mod_cast Nat.pos_of_ne_zero hs
      have hkint : (k : Int) ≤ (a.n - 1 : Nat) := by exact_mod_cast (by omega)
      have hmul : a.step * (k : Int) ≤ a.step * (a.n - 1 : Nat) := by
        simpa only [Int.mul_comm] using Int.mul_le_mul_of_nonneg_left hkint (Int.le_of_lt hpos)
      have hmul' : (k : Int) * a.step ≤ ((a.n - 1 : Nat) : Int) * a.step := by
        simpa only [Int.mul_comm] using hmul
      simp only [Bool.and_eq_true, decide_eq_true_eq, and_assoc]
      refine ⟨by omega, ?_, ?_, ?_⟩
      · exact Int.le_add_of_nonneg_right (Int.mul_nonneg (by omega) (Int.le_of_lt hpos))
      · exact Int.add_le_add_left hmul' a.lo
      · rw [Bool.or_eq_true]
        right
        change (((k : Int) * a.step) % a.step == 0) = true
        rw [beq_iff_eq]
        apply Int.emod_eq_zero_of_dvd
        exact ⟨(k : Int), Int.mul_comm _ _⟩

theorem partialSum_eq_sum (a : Lane) (k : Nat) :
    partialSum a k = ((List.range k).map (fun i : Nat => a.base + (i : Int) * a.step)).sum := by
  induction k with
  | zero => simp [partialSum, tri, TinylambOpt.ResearchGoals.PairAggregates.choose2]
  | succ k ih =>
      rw [partialSum_succ, ih]
      rw [List.range_succ, List.map_append, List.sum_append]
      simp

theorem mem_of_bounds_dvd (a : Progression) (v : Int) (hn : 0 < a.n) (hs : 0 < a.step)
    (hlo : a.lo ≤ v) (hhi : v ≤ lastVal a) (hdvd : (a.step : Int) ∣ v - a.lo) :
    contains a v = true := by
  obtain ⟨q, hq⟩ := hdvd
  have hpos : (0 : Int) < a.step := by exact_mod_cast hs
  have hqnon : 0 ≤ q := Int.nonneg_of_mul_nonneg_right (by omega) hpos
  have hqle : q ≤ (a.n - 1 : Nat) := by
    apply Int.le_of_mul_le_mul_left (b := q) (c := (a.n - 1 : Nat)) _ hpos
    rw [← hq]
    unfold lastVal at hhi
    rw [Int.mul_comm ((a.n - 1 : Nat) : Int) a.step] at hhi
    omega
  apply (contains_iff_mem a v).mpr
  refine ⟨q.toNat, ?_, ?_⟩
  · have hle : q.toNat ≤ a.n - 1 := (Int.toNat_le (m := q) (n := a.n - 1)).mpr hqle
    omega
  · unfold progVal
    rw [Int.toNat_of_nonneg hqnon]
    change v = a.lo + q * a.step
    rw [Int.mul_comm a.step q] at hq
    omega

theorem span_contains_iff (first step high x : Int) (hs : 0 < step) :
    let n := if first ≤ high then ((high - first) / step).toNat + 1 else 0
    contains ⟨first, step.toNat, n⟩ x = true ↔
      first ≤ x ∧ x ≤ high ∧ (step : Int) ∣ x - first := by
  dsimp only
  constructor
  · intro hx
    have hm := (contains_iff_mem ⟨first, step.toNat, if first ≤ high then ((high - first) / step).toNat + 1 else 0⟩ x).mp hx
    obtain ⟨k, hk, hval⟩ := hm
    unfold progVal at hval
    have hstepcast : (step.toNat : Int) = step := Int.toNat_of_nonneg (by omega)
    simp only [hstepcast] at hval
    by_cases hfh : first ≤ high
    · change k < (if first ≤ high then ((high - first) / step).toNat + 1 else 0) at hk
      rw [if_pos hfh] at hk
      have ht : 0 ≤ (high - first) / step :=
        Int.ediv_nonneg (by omega) (Int.le_of_lt hs)
      have htcast : (((high - first) / step).toNat : Int) = (high - first) / step :=
        Int.toNat_of_nonneg ht
      have hkq : (k : Int) ≤ (high - first) / step :=
        (Int.le_ediv_iff_mul_le hs).mpr (by
          have hkNat : k ≤ ((high - first) / step).toNat := by omega
          have hkInt : (k : Int) ≤ (((high - first) / step).toNat : Int) := by exact_mod_cast hkNat
          calc
            (k : Int) * step ≤ (((high - first) / step).toNat : Int) * step :=
              Int.mul_le_mul_of_nonneg_right hkInt (Int.le_of_lt hs)
            _ = ((high - first) / step) * step := by rw [htcast]
            _ ≤ high - first := Int.ediv_mul_le _ (by omega))
      have hkle : (k : Int) * step ≤ high - first :=
        (Int.le_ediv_iff_mul_le hs).mp hkq
      refine ⟨?_, ?_, ?_⟩
      · rw [hval]
        exact Int.le_add_of_nonneg_right (Int.mul_nonneg (by omega) (Int.le_of_lt hs))
      · calc
          x = first + (k : Int) * step := hval
          _ ≤ first + (high - first) := Int.add_le_add_left hkle first
          _ = high := by omega
      · refine ⟨(k : Int), ?_⟩
        calc
          x - first = (k : Int) * step := by omega
          _ = step * (k : Int) := Int.mul_comm _ _
    · simp [hfh] at hk
  · rintro ⟨hlo, hhi, hdvd⟩
    have hfh : first ≤ high := by omega
    rw [if_pos hfh]
    obtain ⟨q, hq⟩ := hdvd
    have hqnon : 0 ≤ q := Int.nonneg_of_mul_nonneg_right (by omega) hs
    have htcast : (((high - first) / step).toNat : Int) = (high - first) / step :=
      Int.toNat_of_nonneg (Int.ediv_nonneg (by omega) (Int.le_of_lt hs))
    have hqle : q ≤ (high - first) / step := by
      apply (Int.le_ediv_iff_mul_le hs).mpr
      calc
        q * step = x - first := by rw [Int.mul_comm q step]; exact hq.symm
        _ ≤ high - first := Int.sub_le_sub_right hhi first
    apply (contains_iff_mem ⟨first, step.toNat, ((high - first) / step).toNat + 1⟩ x).mpr
    refine ⟨q.toNat, ?_, ?_⟩
    · have hle : q.toNat ≤ ((high - first) / step).toNat := by
        apply (Int.toNat_le (m := q) (n := ((high - first) / step).toNat)).mpr
        rw [htcast]
        exact hqle
      exact Nat.lt_succ_of_le hle
    · unfold progVal
      rw [Int.toNat_of_nonneg hqnon]
      change x = first + q * (step.toNat : Int)
      rw [Int.toNat_of_nonneg (by omega : 0 ≤ step)]
      rw [Int.mul_comm step q] at hq
      omega

theorem bezout_spec (a b : Nat) :
    (a.gcd b : Int) = (a : Int) * (bezout a b).1 + (b : Int) * (bezout a b).2 := by
  induction b using Nat.strongRecOn generalizing a with
  | ind b ih =>
      by_cases hb : b = 0
      · subst b
        simp [bezout]
      · have hmod : a % b < b := Nat.mod_lt a (Nat.pos_of_ne_zero hb)
        have hrec := ih (a % b) hmod b
        have hfst : (bezout a b).1 = (bezout b (a % b)).2 := by
          rw [bezout.eq_1]
          simp [hb]
        have hsnd : (bezout a b).2 =
            (bezout b (a % b)).1 - ((a / b : Nat) : Int) * (bezout b (a % b)).2 := by
          rw [bezout.eq_1]
          simp [hb]
        rw [hfst, hsnd]
        rcases hbez : bezout b (a % b) with ⟨x, y⟩
        simp only [hbez]
        have hgcd : a.gcd b = b.gcd (a % b) := by
          rw [Nat.gcd_comm a b, Nat.gcd_rec b a, Nat.gcd_comm]
        rw [hgcd, hrec]
        have hd : (a : Int) = (b : Int) * ((a / b : Nat) : Int) + ((a % b : Nat) : Int) := by
          exact_mod_cast (Nat.div_add_mod a b).symm
        rw [hd]
        grind

theorem contains_const_iff (lo : Int) (n : Nat) (v : Int) :
    contains ⟨lo, 0, n⟩ v = true ↔ 0 < n ∧ v = lo := by
  simp [contains, lastVal]
  omega

theorem contains_bounds (a : Progression) (v : Int) (h : contains a v = true) :
    a.lo ≤ v ∧ v ≤ lastVal a := by
  have hm := (contains_iff_mem a v).mp h
  obtain ⟨k, hk, hval⟩ := hm
  unfold progVal at hval
  have hsnon : (0 : Int) ≤ (a.step : Int) := by exact_mod_cast (Nat.zero_le a.step)
  have hkint : (k : Int) ≤ ((a.n - 1 : Nat) : Int) := by exact_mod_cast (by omega)
  have hmul' : (k : Int) * (a.step : Int) ≤ ((a.n - 1 : Nat) : Int) * (a.step : Int) :=
    Int.mul_le_mul_of_nonneg_right hkint hsnon
  unfold lastVal
  constructor
  · rw [hval]
    exact Int.le_add_of_nonneg_right (Int.mul_nonneg (by exact_mod_cast Nat.zero_le k) hsnon)
  · rw [hval]
    exact Int.add_le_add_left hmul' a.lo

theorem contains_dvd (a : Progression) (v : Int) (h : contains a v = true) :
    (a.step : Int) ∣ v - a.lo := by
  obtain ⟨k, _, hval⟩ := (contains_iff_mem a v).mp h
  unfold progVal at hval
  refine ⟨(k : Int), ?_⟩
  grind

theorem common_gap_dvd (a b : Progression) (v : Int)
    (ha : contains a v = true) (hb : contains b v = true) :
    (a.step.gcd b.step : Int) ∣ b.lo - a.lo := by
  obtain ⟨i, _, hi⟩ := (contains_iff_mem a v).mp ha
  obtain ⟨j, _, hj⟩ := (contains_iff_mem b v).mp hb
  unfold progVal at hi hj
  have hg1 : ((a.step.gcd b.step : Nat) : Int) ∣ (b.step : Int) := by
    exact_mod_cast (Nat.gcd_dvd_right a.step b.step)
  have hg2 : ((a.step.gcd b.step : Nat) : Int) ∣ (a.step : Int) := by
    exact_mod_cast (Nat.gcd_dvd_left a.step b.step)
  have h1' : ((a.step.gcd b.step : Nat) : Int) ∣ (j : Int) * (b.step : Int) :=
    Int.dvd_mul_of_dvd_right hg1
  have h1 : ((a.step.gcd b.step : Nat) : Int) ∣ (b.step : Int) * (j : Int) := by
    simpa [Int.mul_comm] using h1'
  have h2' : ((a.step.gcd b.step : Nat) : Int) ∣ (i : Int) * (a.step : Int) :=
    Int.dvd_mul_of_dvd_right hg2
  have h2 : ((a.step.gcd b.step : Nat) : Int) ∣ (a.step : Int) * (i : Int) := by
    simpa [Int.mul_comm] using h2'
  have heq : (a.step : Int) * (i : Int) - (b.step : Int) * (j : Int) = b.lo - a.lo := by
    have hi' : (a.step : Int) * (i : Int) = v - a.lo := by
      rw [Int.mul_comm]
      omega
    have hj' : (b.step : Int) * (j : Int) = v - b.lo := by
      rw [Int.mul_comm]
      omega
    omega
  rw [← heq]
  exact Int.dvd_sub h2 h1

theorem contains_step_one (lo : Int) (n : Nat) (v : Int) :
    contains ⟨lo, 1, n⟩ v = true ↔ 0 < n ∧ lo ≤ v ∧ v - lo < (n : Int) := by
  rw [contains_iff_mem]
  unfold progMem progVal
  simp only
  constructor
  · rintro ⟨k, hk, hv⟩
    refine ⟨?_, ?_, ?_⟩
    · omega
    · rw [hv]
      simp
      exact Int.le_add_of_nonneg_right (Int.natCast_nonneg k)
    · rw [hv]
      simp
      have hk' : (k : Int) < (n : Int) := by exact_mod_cast hk
      omega
  · rintro ⟨hn, hlo, hlt⟩
    let k := (v - lo).toNat
    have hnon : 0 ≤ v - lo := by omega
    have hkcast : (k : Int) = v - lo := Int.toNat_of_nonneg hnon
    have hklt : k < n := by
      have h' : (k : Int) < (n : Int) := by rw [hkcast]; exact hlt
      exact_mod_cast h'
    refine ⟨k, hklt, ?_⟩
    simp
    omega

theorem contains_of_step_zero (a : Progression) (ha : a.step = 0) (v : Int) :
    contains a v = true ↔ 0 < a.n ∧ v = a.lo := by
  rcases a with ⟨lo, st, n⟩
  simp at ha
  subst st
  simpa using (contains_const_iff lo n v)

theorem mem_progList (p : Progression) (v : Int) :
    v ∈ progList p ↔ contains p v = true := by
  rw [contains_iff_mem]
  unfold progList
  rw [List.mem_map]
  constructor
  · rintro ⟨k, hk, hkv⟩
    exact ⟨k, List.mem_range.mp hk, hkv.symm⟩
  · rintro ⟨k, hk, hkv⟩
    exact ⟨k, List.mem_range.mpr hk, hkv.symm⟩

theorem intersection_step_pos (a b : Progression) : 0 < (intersection a b).step := by
  by_cases han : a.n = 0
  · simp [intersection, han]
  by_cases hbn : b.n = 0
  · simp [intersection, han, hbn]
  by_cases has : a.step = 0
  · simp [intersection, han, hbn, has]
  by_cases hbs : b.step = 0
  · simp [intersection, han, hbn, has, hbs]
  have hg : 0 < a.step.gcd b.step := Nat.gcd_pos_of_pos_left b.step (Nat.pos_of_ne_zero has)
  have hdiv : 0 < a.step / a.step.gcd b.step :=
    Nat.div_pos (Nat.le_of_dvd (Nat.pos_of_ne_zero has) (Nat.gcd_dvd_left a.step b.step)) hg
  have hper : 0 < (a.step / a.step.gcd b.step) * b.step := Nat.mul_pos hdiv (Nat.pos_of_ne_zero hbs)
  by_cases hgap : (b.lo - a.lo) % (a.step.gcd b.step : Int) = 0
  · simp [intersection, han, hbn, has, hbs, hgap, hper]
  · simp [intersection, han, hbn, has, hbs, hgap]

theorem contains_values_lane (a : Lane) (v : Int) :
    contains (values a) v = true ↔ ∃ i < a.n, v = a.base + (i : Int) * a.step := by
  constructor
  · intro h
    rcases (contains_iff_mem (values a) v).mp h with ⟨k, hk, hv⟩
    unfold progVal at hv
    dsimp [values] at hv hk
    by_cases hneg : a.step < 0
    · have hAbs : ((a.step.natAbs : Nat) : Int) = -a.step := by
        have ht := Int.natAbs_of_nonneg (show 0 ≤ -a.step by omega)
        simpa [Int.natAbs_neg] using ht
      simp [hneg, hAbs, show ¬ 0 ≤ a.step by omega] at hv
      refine ⟨a.n - 1 - k, ?_, ?_⟩
      · omega
      · have hcast : ((a.n - 1 - k : Nat) : Int) = (a.n : Int) - 1 - (k : Int) := by omega
        rw [hcast]
        grind
    · have hAbs : ((a.step.natAbs : Nat) : Int) = a.step :=
        Int.natAbs_of_nonneg (by omega)
      simp [hneg, hAbs] at hv
      exact ⟨k, hk, by omega⟩
  · rintro ⟨i, hi, rfl⟩
    rw [contains_iff_mem]
    unfold progMem progVal
    dsimp [values] at hi ⊢
    by_cases hneg : a.step < 0
    · have hAbs : ((a.step.natAbs : Nat) : Int) = -a.step := by
        have ht := Int.natAbs_of_nonneg (show 0 ≤ -a.step by omega)
        simpa [Int.natAbs_neg] using ht
      simp [hneg, hAbs, show ¬ 0 ≤ a.step by omega]
      refine ⟨a.n - 1 - i, ?_, ?_⟩
      · omega
      · have hcast : ((a.n - 1 - i : Nat) : Int) = (a.n : Int) - 1 - (i : Int) := by omega
        rw [hcast]
        grind
    · have hAbs : ((a.step.natAbs : Nat) : Int) = a.step :=
        Int.natAbs_of_nonneg (by omega)
      simp [hneg, hAbs]
      exact ⟨i, hi, rfl⟩

theorem intersection_const_left_n (a b : Progression) (ha : a.step = 0)
    (hanp : 0 < a.n) :
    (intersection a b).n = if contains b a.lo = true then 1 else 0 := by
  by_cases hbn : b.n = 0
  · have hc : contains b a.lo = false := by
      cases h' : contains b a.lo
      · rfl
      · obtain ⟨k, hk, _⟩ := (contains_iff_mem b a.lo).mp h'
        omega
    simp [intersection, hbn, hc]
  · unfold intersection
    simp [Nat.ne_of_gt hanp, hbn, ha]

theorem positions_mem (a : Lane) (i : Nat) (hi : i < a.n) :
    contains (positions a) (a.start + i * a.stride) = true := by
  rw [contains_iff_mem]
  unfold progMem progVal positions
  exact ⟨i, hi, rfl⟩

theorem inter_step_dvd (a : Lane) (ha : 0 < a.stride) (m : Progression)
    (hm : 0 < m.step) (hpos : 0 < (intersection (positions a) m).n) :
    (intersection (positions a) m).step % a.stride = 0 := by
  let g := a.stride.gcd m.step
  let per := (a.stride / g) * m.step
  have hgpos : 0 < g := Nat.gcd_pos_of_pos_left m.step ha
  have hdivpos : 0 < a.stride / g :=
    Nat.div_pos (Nat.le_of_dvd ha (Nat.gcd_dvd_left a.stride m.step)) hgpos
  have hperpos : 0 < per := Nat.mul_pos hdivpos hm
  have hga : g ∣ a.stride := Nat.gcd_dvd_left a.stride m.step
  have hgm : g ∣ m.step := Nat.gcd_dvd_right a.stride m.step
  have hmul1 : per * g = a.stride * m.step := by
    dsimp [per]
    calc
      ((a.stride / g) * m.step) * g = (a.stride / g) * g * m.step := by ac_rfl
      _ = a.stride * m.step := by rw [Nat.div_mul_cancel hga]
  have hmul2 : (a.stride * (m.step / g)) * g = a.stride * m.step := by
    calc
      (a.stride * (m.step / g)) * g = a.stride * ((m.step / g) * g) := by ac_rfl
      _ = a.stride * m.step := by rw [Nat.div_mul_cancel hgm]
  have hper : per = a.stride * (m.step / g) :=
    Nat.mul_right_cancel hgpos (hmul1.trans hmul2.symm)
  have han : a.n ≠ 0 := by
    intro h
    have hz : (intersection (positions a) m).n = 0 := by simp [intersection, positions, h]
    omega
  have hmn : m.n ≠ 0 := by
    intro h
    have hz : (intersection (positions a) m).n = 0 := by simp [intersection, h]
    omega
  by_cases hgap : (m.lo - a.start) % (g : Int) = 0
  · dsimp [g] at hgap ⊢
    have hI : (intersection (positions a) m).step = per := by
      unfold intersection
      simp [positions, han, hmn, Nat.ne_of_gt ha, Nat.ne_of_gt hm, hgap]
      dsimp [per, g]
    rw [hI, hper]
    exact Nat.mod_eq_zero_of_dvd ⟨m.step / g, rfl⟩
  · dsimp [g] at hgap ⊢
    have hI : (intersection (positions a) m).n = 0 := by
      unfold intersection
      simp [positions, han, hmn, Nat.ne_of_gt ha, Nat.ne_of_gt hm, hgap]
    omega

theorem common_pos_value (a : Lane) (ha : 0 < a.stride) (q : Progression)
    (hmem : ∀ v : Int, contains q v = true → contains (positions a) v = true)
    (hdvd : q.step % a.stride = 0) (hqn : 0 < q.n) (k : Nat) (hk : k < q.n) :
    a.base + ((progVal q k - a.start) / (a.stride : Int)) * a.step =
      firstAt a q + (k : Int) * slopeAt a q := by
  have hmemQlo : contains q q.lo = true := by
    rw [contains_iff_mem]
    unfold progMem progVal
    exact ⟨0, hqn, by simp⟩
  have hmemP : contains (positions a) q.lo = true := hmem q.lo hmemQlo
  rw [contains_iff_mem] at hmemP
  unfold progMem progVal positions at hmemP
  rcases hmemP with ⟨i0, hi0, hlo⟩
  have hstep : q.step = (q.step / a.stride) * a.stride :=
    (Nat.div_mul_cancel (Nat.dvd_of_mod_eq_zero hdvd)).symm
  have hqk : progVal q k = q.lo + (k : Int) * (q.step : Int) := rfl
  have hcastlo : (q.lo - a.start : Int) = (i0 : Int) * (a.stride : Int) := by grind
  have hn : (a.stride : Int) ≠ 0 := by exact_mod_cast (Nat.ne_of_gt ha)
  have hdivlo : (q.lo - a.start) / (a.stride : Int) = (i0 : Int) := by
    rw [hcastlo, Int.mul_comm (i0 : Int) (a.stride : Int)]
    exact Int.mul_ediv_cancel_left _ hn
  have hcaststep : (q.step : Int) = ((q.step / a.stride : Nat) : Int) * (a.stride : Int) := by
    exact_mod_cast hstep
  have hval : progVal q k - a.start =
      ((i0 : Int) + (k : Int) * (q.step / a.stride : Int)) * (a.stride : Int) := by
    rw [hqk]
    calc
      q.lo + (k : Int) * (q.step : Int) - a.start =
          (q.lo - a.start) + (k : Int) * (q.step : Int) := by grind
      _ = (i0 : Int) * (a.stride : Int) +
          (k : Int) * (((q.step / a.stride : Nat) : Int) * (a.stride : Int)) := by
            rw [hcastlo, hcaststep]
      _ = ((i0 : Int) + (k : Int) * (q.step / a.stride : Int)) * (a.stride : Int) := by grind
  have hdiv : (progVal q k - a.start) / (a.stride : Int) =
      (i0 : Int) + (k : Int) * (q.step / a.stride : Int) := by
    rw [hval]
    rw [Int.mul_comm (((i0 : Int) + (k : Int) * (q.step / a.stride : Int))) (a.stride : Int)]
    exact Int.mul_ediv_cancel_left _ hn
  dsimp [firstAt, slopeAt]
  rw [hdivlo, hdiv]
  rw [hstep]
  push_cast
  grind

theorem sum_affine (n : Nat) (x d : Int) :
    ((List.range n).map (fun k : Nat => x + (k : Int) * d)).sum = (n : Int) * x + tri n * d := by
  induction n with
  | zero => simp [tri, TinylambOpt.ResearchGoals.PairAggregates.choose2]
  | succ n ih =>
      rw [List.range_succ, List.map_append, List.sum_append, ih]
      rw [tri_succ]
      push_cast
      grind

theorem deleted_at_most_one (a : Lane) (ha : 0 < a.stride) (m : Progression)
    (hm : m.step = 0) : (intersection (positions a) m).n ≤ 1 := by
  unfold intersection
  by_cases han : a.n = 0
  · simp [positions, han]
  by_cases hmn : m.n = 0
  · simp [positions, hmn]
  by_cases hcs : contains (positions a) m.lo
  · by_cases hc2 : contains (⟨a.start, a.stride, a.n⟩ : Progression) m.lo <;>
      simp [positions, han, hmn, Nat.ne_of_gt ha, hm, hcs, hc2]
  · by_cases hc2 : contains (⟨a.start, a.stride, a.n⟩ : Progression) m.lo <;>
      simp [positions, han, hmn, Nat.ne_of_gt ha, hm, hcs, hc2]

theorem inter_step_pos_both (a b : Lane) (ha : 0 < a.stride) (hb : 0 < b.stride)
    (hpos : 0 < (intersection (positions a) (positions b)).n) :
    0 < (intersection (positions a) (positions b)).step := by
  let I := intersection (positions a) (positions b)
  change 0 < I.n at hpos
  by_cases hs : I.step = 0
  · exfalso
    have hle1 : I.n = 0 := by
      dsimp [I] at hs ⊢
      unfold intersection at hs ⊢
      by_cases han : a.n = 0
      · simp [positions, han]
      by_cases hbn : b.n = 0
      · simp [positions, hbn]
      have hgpos : 0 < a.stride.gcd b.stride := Nat.gcd_pos_of_pos_left b.stride ha
      have hdivpos : 0 < a.stride / a.stride.gcd b.stride :=
        Nat.div_pos (Nat.le_of_dvd ha (Nat.gcd_dvd_left a.stride b.stride)) hgpos
      have hperpos : 0 < (a.stride / a.stride.gcd b.stride) * b.stride := Nat.mul_pos hdivpos hb
      by_cases hgap : (b.start - a.start) % (a.stride.gcd b.stride : Int) = 0
      · simp [positions, han, hbn, Nat.ne_of_gt ha, Nat.ne_of_gt hb, hgap] at hs
        omega
      · simp [positions, han, hbn, Nat.ne_of_gt ha, Nat.ne_of_gt hb, hgap]
    omega
  · exact Nat.pos_of_ne_zero hs

theorem inter_step_dvd_second (a b : Lane) (ha : 0 < a.stride) (hb : 0 < b.stride)
    (hpos : 0 < (intersection (positions a) (positions b)).n) :
    (intersection (positions a) (positions b)).step % b.stride = 0 := by
  let g := a.stride.gcd b.stride
  let per := (a.stride / g) * b.stride
  have hgpos : 0 < g := Nat.gcd_pos_of_pos_left b.stride ha
  have hdivpos : 0 < a.stride / g :=
    Nat.div_pos (Nat.le_of_dvd ha (Nat.gcd_dvd_left a.stride b.stride)) hgpos
  have hperpos : 0 < per := Nat.mul_pos hdivpos hb
  have han : a.n ≠ 0 := by
    intro h
    have hz : (intersection (positions a) (positions b)).n = 0 := by simp [intersection, positions, h]
    omega
  have hbn : b.n ≠ 0 := by
    intro h
    have hz : (intersection (positions a) (positions b)).n = 0 := by simp [intersection, positions, h]
    omega
  by_cases hgap : (b.start - a.start) % (g : Int) = 0
  · dsimp [g] at hgap ⊢
    have hI : (intersection (positions a) (positions b)).step = per := by
      unfold intersection
      simp [positions, han, hbn, Nat.ne_of_gt ha, Nat.ne_of_gt hb, hgap]
      dsimp [per, g]
    rw [hI]
    exact Nat.mod_eq_zero_of_dvd ⟨a.stride / g, by dsimp [per]; rw [Nat.mul_comm]⟩
  · dsimp [g] at hgap ⊢
    have hI : (intersection (positions a) (positions b)).n = 0 := by
      unfold intersection
      simp [positions, han, hbn, Nat.ne_of_gt ha, Nat.ne_of_gt hb, hgap]
    omega

theorem sum_product_affine (n : Nat) (x y dx dy : Int) :
    ((List.range n).map (fun k : Nat => (x + (k : Int) * dx) * (y + (k : Int) * dy))).sum =
      (n : Int) * x * y + tri n * (x * dy + y * dx) + squares n * dx * dy := by
  induction n with
  | zero => simp [tri, squares, TinylambOpt.ResearchGoals.PairAggregates.choose2]
  | succ n ih =>
      rw [List.range_succ, List.map_append, List.sum_append, ih, tri_succ, squares_succ]
      push_cast
      grind

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_08e8c6db9b
