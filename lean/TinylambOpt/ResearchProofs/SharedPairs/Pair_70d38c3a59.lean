import TinylambOpt.ResearchGoals.Atlas.EncodedPages

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_70d38c3a59
open TinylambOpt.ResearchGoals.Atlas.EncodedPages

namespace V1
def lmValue (c : Config) (i : Nat) : Int :=
  c.base + c.step * (i / width c : Nat) + c.bias * (i % width c : Nat)

def progVal (a : Progression) (k : Nat) : Int := a.lo + (k : Int) * a.step

def progMem (a : Progression) (v : Int) : Prop :=
  ∃ k, k < a.n ∧ v = progVal a k

def progVals (p : Progression) : List Int :=
  (List.range p.n).map (fun i : Nat => p.lo + (i : Int) * p.step)

def lanePoints (a : Lane) : List (Nat × Int) :=
  (List.range a.n).map (fun i : Nat => (a.start + i * a.stride, a.base + (i : Int) * a.step))

def laneVals (a : Lane) : List Int :=
  (List.range a.n).map (fun q : Nat => a.base + (q : Int) * a.step)

def hit (b : Lane) (v : Int) : Nat :=
  (List.range b.n).countP (fun i => v == b.base + b.step * Int.ofNat i)

def stripedValue (p : Nat) (make : Nat → Int × Int) (i : Nat) : Int :=
  let (z, d) := make (i % p)
  z + d * ((i / p : Nat) : Int)

def progList (p : Progression) : List Int := (List.range p.n).map (progVal p)




def laneVal (a : Lane) (i : Nat) : Int := a.base + (i : Int) * a.step


def laneValueAt (a : Lane) (v : Int) : Int :=
  a.base + ((v - (a.start : Int)) / (a.stride : Int)) * a.step

def bValueAt (b : Lane) (v : Int) : Int :=
  b.base + ((v - (b.start : Int)) / (b.stride : Int)) * b.step

theorem list_sum_perm {l₁ l₂ : List Int} (p : l₁.Perm l₂) : l₁.sum = l₂.sum := by
  induction p with
  | nil => rfl
  | cons a p ih => simpa using ih
  | swap a b l => simp; omega
  | trans p₁ p₂ ih₁ ih₂ => rw [ih₁, ih₂]

theorem perm_length {α : Type} {l₁ l₂ : List α} (p : l₁.Perm l₂) :
    l₁.length = l₂.length := p.length_eq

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

theorem filterMap_some_eq_map {α β : Type} (l : List α) (f : α → β) :
    l.filterMap (fun x => some (f x)) = l.map f := by
  induction l with
  | nil => rfl
  | cons x xs ih => simp [ih]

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

theorem filterMap_congr' {α β : Type} {l : List α} {f g : α → Option β}
    (h : ∀ x ∈ l, f x = g x) : l.filterMap f = l.filterMap g := by
  induction l with
  | nil => rfl
  | cons x xs ih =>
      simp only [List.filterMap_cons]
      rw [h x (by simp), ih (fun y hy => h y (by simp [hy]))]

theorem list_sum_append_int (l₁ l₂ : List Int) :
    (l₁ ++ l₂).sum = l₁.sum + l₂.sum := by
  induction l₁ with
  | nil => simp
  | cons x xs ih => simp [ih]; omega

theorem list_map_append {α β : Type} (f : α → β) (l₁ l₂ : List α) :
    (l₁ ++ l₂).map f = l₁.map f ++ l₂.map f := by
  induction l₁ <;> simp [*]

theorem range_filterMap_all {α : Type} (n : Nat) (f : Nat → Option α) (g : Nat → α)
    (h : ∀ i, i < n → f i = some (g i)) :
    (List.range n).filterMap f = (List.range n).map g := by
  rw [← filterMap_some_eq_map (List.range n) g]
  apply filterMap_congr'
  intro i hi
  exact h i (List.mem_range.mp hi)

theorem reduced_coprime (a b : Nat) (ha : 0 < a) (hb : 0 < b) :
    (a / a.gcd b).gcd (b / a.gcd b) = 1 := by
  exact Nat.gcd_div_gcd_div_gcd_of_pos_left ha

theorem sum_map_mul_int (l : List Int) (c : Int) :
    (l.map (fun x => c * x)).sum = c * l.sum := by
  induction l with
  | nil => simp
  | cons x xs ih => simp [ih, Int.mul_add]

theorem bezout_reduced_inverse (a b : Nat) (ha : 0 < a) (hb : 0 < b) :
    ((((a / a.gcd b : Nat) : Int) * (bezout (a / a.gcd b) (b / a.gcd b)).1) - 1) %
        (b / a.gcd b : Nat) = 0 := by
  let g := a.gcd b
  let A := a / g
  let B := b / g
  have hg : 0 < g := Nat.gcd_pos_of_pos_left b ha
  have hA : 0 < A := Nat.div_gcd_pos_of_pos_left b ha
  have hB : 0 < B := Nat.div_gcd_pos_of_pos_right a hb
  have hcop : A.gcd B = 1 := by
    simpa [A, B, g] using reduced_coprime a b ha hb
  have hspec := bezout_spec A B
  rw [hcop] at hspec
  simp only [Int.ofNat_one] at hspec
  apply Int.emod_eq_zero_of_dvd
  refine ⟨-(bezout A B).2, ?_⟩
  change (A : Int) * (bezout A B).1 - 1 = (B : Int) * -(bezout A B).2
  rw [hspec]
  grind

theorem decide_eq_of_iff {a b : Prop} [Decidable a] [Decidable b] (h : a ↔ b) :
    decide a = decide b := by
  by_cases ha : a
  · have hb : b := h.mp ha
    simp [ha, hb]
  · have hb : ¬ b := fun hb => ha (h.mpr hb)
    simp [ha, hb]

theorem filter_congr_bool {α : Type} (l : List α) (p q : α → Bool)
    (h : ∀ x ∈ l, p x = q x) : l.filter p = l.filter q := by
  induction l with
  | nil => rfl
  | cons x xs ih =>
      simp only [List.filter_cons]
      rw [h x (by simp), ih (fun y hy => h y (by simp [hy]))]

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

theorem map_pair_filter {α β : Type} (xs : List α) (f : α → Nat) (g : α → β)
    (p : Nat → Bool) :
    (xs.map (fun x => (f x, g x))).filter (fun r => p r.1) =
      (xs.filter (fun x => p (f x))).map (fun x => (f x, g x)) := by
  induction xs with
  | nil => rfl
  | cons x xs ih => by_cases h : p (f x) <;> simp [h, ih]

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

theorem contains_span_iff (first step high v : Int) (hs : 0 < step) :
    contains ⟨first, step.toNat, if first ≤ high then ((high - first) / step).toNat + 1 else 0⟩ v = true ↔
      first ≤ v ∧ v ≤ high ∧ step ∣ v - first := by
  change (let n := if first ≤ high then ((high - first) / step).toNat + 1 else 0;
    contains ⟨first, step.toNat, n⟩ v = true ↔ first ≤ v ∧ v ≤ high ∧ step ∣ v - first)
  exact span_contains_iff first step high v hs


theorem sum_map_add_int {α : Type} (l : List α) (f g : α → Int) :
    ((l.map fun x => f x + g x).sum) = (l.map f).sum + (l.map g).sum := by
  induction l with
  | nil => simp
  | cons x xs ih => simp [ih]; omega

theorem contains_span_nat_iff (first : Int) (step : Nat) (high v : Int)
    (hs : 0 < (step : Int)) :
    contains ⟨first, step, if first ≤ high then ((high - first) / (step : Int)).toNat + 1 else 0⟩ v = true ↔
      first ≤ v ∧ v ≤ high ∧ (step : Int) ∣ v - first := by
  have h := contains_span_iff first (step : Int) high v hs
  have hcast' : (((step : Int).toNat : Nat) : Int) = (step : Int) := by
    exact Int.toNat_of_nonneg (by exact_mod_cast (Nat.zero_le step))
  have hcast : (step : Int).toNat = step := by exact_mod_cast hcast' 
  simpa [hcast] using h

theorem sum_map_sub {α : Type} (l : List α) (f g : α → Int) :
    ((l.map fun x => f x - g x).sum) = (l.map f).sum - (l.map g).sum := by
  induction l with
  | nil => simp
  | cons x xs ih => simp [ih]; omega

theorem lcm_dvd_of_dvd (a b : Nat) (ha : 0 < a) (hb : 0 < b) (x : Int)
    (hxa : (a : Int) ∣ x) (hxb : (b : Int) ∣ x) :
    (((a / a.gcd b) * b : Nat) : Int) ∣ x := by
  let g := a.gcd b
  let A := a / g
  let B := b / g
  have hg : 0 < g := Nat.gcd_pos_of_pos_left b ha
  have ha_eq_nat : a = g * A := by
    simpa [g, A] using (Nat.mul_div_cancel' (Nat.gcd_dvd_left a b)).symm
  have hb_eq_nat : b = g * B := by
    simpa [g, B] using (Nat.mul_div_cancel' (Nat.gcd_dvd_right a b)).symm
  have ha_eq : (a : Int) = (g : Int) * (A : Int) := by exact_mod_cast ha_eq_nat
  have hb_eq : (b : Int) = (g : Int) * (B : Int) := by exact_mod_cast hb_eq_nat
  obtain ⟨p, hp⟩ := hxa
  have hx_form : x = (g : Int) * ((A : Int) * p) := by
    rw [hp, ha_eq]
    ac_rfl
  have hdiv0 : (g : Int) * (B : Int) ∣ (g : Int) * ((A : Int) * p) := by
    rw [← hx_form, ← hb_eq]
    exact hxb
  have hB_dvd : (B : Int) ∣ (A : Int) * p :=
    Int.dvd_of_mul_dvd_mul_left (by exact_mod_cast (show g ≠ 0 by omega)) hdiv0
  obtain ⟨t, ht⟩ := hB_dvd
  have hcop : A.gcd B = 1 := by
    simpa [A, B, g] using reduced_coprime a b ha hb
  have hbez := bezout_spec A B
  rw [hcop] at hbez
  simp only [Int.ofNat_one] at hbez
  have hB_dvd_p : (B : Int) ∣ p := by
    refine ⟨(bezout A B).1 * t + (bezout A B).2 * p, ?_⟩
    calc
      p = ((A : Int) * (bezout A B).1 + (B : Int) * (bezout A B).2) * p := by rw [← hbez]; simp
      _ = (bezout A B).1 * ((A : Int) * p) + (B : Int) * ((bezout A B).2 * p) := by
        rw [Int.add_mul]
        ac_rfl
      _ = (bezout A B).1 * ((B : Int) * t) + (B : Int) * ((bezout A B).2 * p) := by rw [ht]
      _ = (B : Int) * ((bezout A B).1 * t) + (B : Int) * ((bezout A B).2 * p) := by ac_rfl
      _ = (B : Int) * ((bezout A B).1 * t + (bezout A B).2 * p) := by rw [Int.mul_add]
  obtain ⟨q, hq⟩ := hB_dvd_p
  refine ⟨q, ?_⟩
  rw [hx_form, hq]
  have hper : ((a / a.gcd b) * b : Nat) = g * (A * B) := by
    dsimp [A, B, g]
    have hb' : b = a.gcd b * (b / a.gcd b) := by
      exact (Nat.mul_div_cancel' (Nat.gcd_dvd_right a b)).symm
    calc
      (a / a.gcd b) * b = (a / a.gcd b) * (a.gcd b * (b / a.gcd b)) :=
        congrArg (fun t : Nat => (a / a.gcd b) * t) hb' 
      _ = a.gcd b * ((a / a.gcd b) * (b / a.gcd b)) := by ac_rfl
  rw [hper]
  push_cast
  ac_rfl

theorem sum_map_add_nat {α : Type} (l : List α) (f g : α → Nat) :
    ((l.map fun x => f x + g x).sum) = (l.map f).sum + (l.map g).sum := by
  induction l with
  | nil => simp
  | cons x xs ih => simp [ih]; omega

theorem root_dvd (as bs : Nat) (ha : 0 < as) (hb : 0 < bs) (alo blo gap : Int)
    (hgapdef : gap = blo - alo) (hgap : (as.gcd bs : Int) ∣ gap) :
    let g := as.gcd bs
    let A := as / g
    let B := bs / g
    let root := alo + (as : Int) * ((gap / (g : Int) * (bezout A B).1) % (B : Int))
    (as : Int) ∣ root - alo ∧ (bs : Int) ∣ root - blo := by
  dsimp only
  let g := as.gcd bs
  let A := as / g
  let B := bs / g
  let t := (gap / (g : Int) * (bezout A B).1) % (B : Int)
  have hg : 0 < g := Nat.gcd_pos_of_pos_left bs ha
  have hA : 0 < A := Nat.div_gcd_pos_of_pos_left bs ha
  have hB : 0 < B := Nat.div_gcd_pos_of_pos_right as hb
  have hasg : (as : Int) = (g : Int) * (A : Int) := by
    exact_mod_cast (Nat.mul_div_cancel' (Nat.gcd_dvd_left as bs)).symm
  have hbsg : (bs : Int) = (g : Int) * (B : Int) := by
    exact_mod_cast (Nat.mul_div_cancel' (Nat.gcd_dvd_right as bs)).symm
  obtain ⟨z, hz⟩ := hgap
  have hzdiv : gap / (g : Int) = z := Int.ediv_eq_of_eq_mul_right (by omega) hz
  have hinv := bezout_reduced_inverse as bs ha hb
  have hinv' : (B : Int) ∣ (A : Int) * (bezout A B).1 - 1 :=
    Int.dvd_of_emod_eq_zero (by simpa [A, B, g] using hinv)
  have hmod := Int.mul_ediv_add_emod (z * (bezout A B).1) (B : Int)
  have hrem : z * (bezout A B).1 - t =
      (B : Int) * ((z * (bezout A B).1) / (B : Int)) := by
    dsimp [t]
    rw [hzdiv]
    omega
  have hdiff : (B : Int) ∣ z * ((A : Int) * (bezout A B).1 - 1) :=
    Int.dvd_mul_of_dvd_right hinv'
  have hmult : (B : Int) ∣ (A : Int) * (z * (bezout A B).1 - t) :=
    Int.dvd_mul_of_dvd_right (Int.dvd_of_emod_eq_zero (by
      rw [hrem]
      exact Int.emod_eq_zero_of_dvd ⟨_, rfl⟩))
  have hcomb : (B : Int) ∣ (A : Int) * t - z := by
    have heq : z * ((A : Int) * (bezout A B).1 - 1) -
        (A : Int) * (z * (bezout A B).1 - t) = (A : Int) * t - z := by grind
    rw [← heq]
    exact Int.dvd_sub hdiff hmult
  have hbs : (bs : Int) ∣ (as : Int) * t - gap := by
    rw [hbsg, hasg, hz]
    have hh := Int.mul_dvd_mul_left (g : Int) hcomb
    simpa only [Int.mul_sub, Int.mul_assoc] using hh
  constructor
  · have hroot : alo + (as : Int) * ((gap / (g : Int) * (bezout A B).1) % (B : Int)) - alo =
        (as : Int) * t := by dsimp [t]; omega
    rw [hroot]
    exact ⟨t, rfl⟩
  · have hroot : alo + (as : Int) * ((gap / (g : Int) * (bezout A B).1) % (B : Int)) - blo =
        (as : Int) * t - gap := by dsimp [t]; omega
    rw [hroot]
    exact hbs

theorem sum_map_le_nat {α : Type} (l : List α) (f g : α → Nat)
    (h : ∀ x ∈ l, f x ≤ g x) : (l.map f).sum ≤ (l.map g).sum := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      exact Nat.add_le_add (h x (by simp)) (ih (fun y hy => h y (by simp [hy])))

theorem first_root_dvd (low root first period : Int) (hp : 0 < period)
    (hfirst : first = low + (root - low) % period) : period ∣ first - root := by
  have hm := Int.mul_ediv_add_emod (root - low) period
  refine ⟨-((root - low) / period), ?_⟩
  grind

theorem sum_map_sub_nat {α : Type} (l : List α) (f g : α → Nat)
    (h : ∀ x ∈ l, g x ≤ f x) :
    ((l.map fun x => f x - g x).sum) = (l.map f).sum - (l.map g).sum := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      have hle : (xs.map g).sum ≤ (xs.map f).sum :=
        sum_map_le_nat xs g f (fun y hy => h y (by simp [hy]))
      have hx : g x ≤ f x := h x (by simp)
      simp only [List.map_cons, List.sum_cons]
      rw [ih (fun y hy => h y (by simp [hy]))]
      omega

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

theorem countP_eq_sum {α : Type} (l : List α) (p : α → Bool) :
    l.countP p = (l.map (fun x => if p x then 1 else 0)).sum := by
  induction l with
  | nil => rfl
  | cons x xs ih => by_cases h : p x <;> simp [h, ih] <;> omega

theorem first_le_of_congruence (low root first x period : Int) (hp : 0 < period)
    (hfirst : first = low + (root - low) % period) (hx : low ≤ x)
    (hxdvd : period ∣ x - root) : first ≤ x := by
  have hremnon : 0 ≤ (root - low) % period := Int.emod_nonneg _ (by omega)
  have hremlt : (root - low) % period < period := Int.emod_lt_of_pos _ hp
  have hflow : low ≤ first := by omega
  have hfhigh : first < low + period := by omega
  have hfroot := first_root_dvd low root first period hp hfirst
  by_cases hle : first ≤ x
  · exact hle
  · exfalso
    have hlt : x < first := by omega
    have hpos : 0 < first - x := by omega
    have hltp : first - x < period := by omega
    have hdiff : period ∣ first - x := by
      have heq : (first - root) - (x - root) = first - x := by omega
      rw [← heq]
      exact Int.dvd_sub hfroot hxdvd
    obtain ⟨k, hk⟩ := hdiff
    have hkpos : 0 < k := Int.pos_of_mul_pos_right (by omega) hp
    have hkge : 1 ≤ k := by omega
    have hmul := Int.mul_le_mul_of_nonneg_left hkge (Int.le_of_lt hp)
    omega

theorem contains_const_iff (lo : Int) (n : Nat) (v : Int) :
    contains ⟨lo, 0, n⟩ v = true ↔ 0 < n ∧ v = lo := by
  simp [contains, lastVal]
  omega

theorem countP_between_eq_sub {α : Type} (l : List α) (p q : α → Bool)
    (h : ∀ x ∈ l, q x = true → p x = true) :
    l.countP (fun x => p x && !q x) = l.countP p - l.countP q := by
  have hqlen : l.countP q = (l.filter q).length := List.countP_eq_length_filter
  have hqa : l.countP q = (l.filter q).countP p := by
    rw [hqlen]
    exact (List.countP_eq_length.mpr (fun x hx =>
      h x (List.mem_filter.mp hx).1 (List.mem_filter.mp hx).2)).symm
  have hleft : l.countP (fun x => p x && !q x) = (l.filter fun a => !q a).countP p := by
    rw [← List.countP_filter (p := p) (q := fun a => !q a)]
  have hpart := List.countP_eq_countP_filter_add l p q
  rw [hleft, hpart, hqa]
  exact (Nat.add_sub_cancel_left _ _).symm

theorem contains_one_iff (lo : Int) (v : Int) :
    contains ⟨lo, 1, 1⟩ v = true ↔ v = lo := by
  simp [contains, lastVal]
  omega

theorem sum_map_ite_zero {α : Type} (l : List α) (p : α → Bool) (f : α → Int) :
    ((l.filter p).map f).sum = (l.map (fun x => if p x then f x else 0)).sum := by
  induction l with
  | nil => simp
  | cons x xs ih => by_cases h : p x <;> simp [h, ih]

theorem sum_map_const_int {α : Type} (l : List α) (v : Int) :
    (l.map (fun _ => v)).sum = (l.length : Int) * v := by
  induction l with
  | nil => simp
  | cons x xs ih => simp [ih, Int.natCast_add, Int.add_mul]; omega

theorem sum_range_succ (f : Nat → Int) (n : Nat) :
    ((List.range (n + 1)).map f).sum = ((List.range n).map f).sum + f n := by
  rw [show n + 1 = Nat.succ n by omega, List.range_succ, List.map_append, List.sum_append]
  simp

theorem sum_natCast_eq {α : Type} (l : List α) (g : α → Nat) :
    ((l.map (fun x => (g x : Int))).sum) = (((l.map g).sum : Nat) : Int) := by
  induction l with
  | nil => simp
  | cons x xs ih => simp [ih, Int.natCast_add]

theorem tri_succ (k : Nat) : tri (k + 1) = tri k + (k : Int) := by
  dsimp [tri]
  rw [choose2_succ]
  simp [Int.natCast_add]

theorem contains_iff_progVals (p : Progression) (v : Int) :
    contains p v = true ↔ v ∈ progVals p := by
  rw [contains_iff_mem]
  unfold progMem progVal progVals
  rw [List.mem_map]
  constructor
  · rintro ⟨k, hk, hval⟩
    refine ⟨k, ?_, hval.symm⟩
    simpa using hk
  · rintro ⟨k, hk, hval⟩
    refine ⟨k, ?_, hval.symm⟩
    simpa using hk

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

theorem count_eq_one_of_nodup_mem (l : List Int) (hnd : l.Nodup) {a : Int}
    (ha : a ∈ l) : l.count a = 1 := by
  induction l with
  | nil => simp at ha
  | cons x xs ih =>
      rw [List.count_cons]
      simp only [List.nodup_cons] at hnd
      rcases hnd with ⟨hxnot, hxsnd⟩
      simp only [List.mem_cons] at ha
      by_cases hxa : x = a
      · subst x
        have hc : xs.count a = 0 := List.count_eq_zero_of_not_mem hxnot
        simp [hc]
      · have hax : a ∈ xs := by rcases ha with rfl | h <;> simp_all
        have hc := ih hxsnd hax
        simp [hxa, hc]

theorem partialSum_succ (a : Lane) (k : Nat) :
    partialSum a (k + 1) = partialSum a k + (a.base + (k : Int) * a.step) := by
  rw [partialSum, partialSum, tri_succ]
  simp [Int.natCast_add, Int.add_mul]
  omega

theorem partialSum_eq_sum (a : Lane) (k : Nat) :
    partialSum a k = ((List.range k).map (fun i : Nat => a.base + (i : Int) * a.step)).sum := by
  induction k with
  | zero => simp [partialSum, tri, TinylambOpt.ResearchGoals.PairAggregates.choose2]
  | succ k ih =>
      rw [partialSum_succ, ih]
      rw [List.range_succ, List.map_append, List.sum_append]
      simp

theorem perm_of_nodup_mem (l₁ l₂ : List Int) (h₁ : l₁.Nodup) (h₂ : l₂.Nodup)
    (hmem : ∀ a : Int, a ∈ l₁ ↔ a ∈ l₂) : l₁.Perm l₂ := by
  apply (List.perm_iff_count).mpr
  intro a
  by_cases ha : a ∈ l₁
  · have ha2 : a ∈ l₂ := (hmem a).mp ha
    rw [count_eq_one_of_nodup_mem l₁ h₁ ha, count_eq_one_of_nodup_mem l₂ h₂ ha2]
  · have ha2 : ¬ a ∈ l₂ := fun h => ha ((hmem a).mpr h)
    rw [List.count_eq_zero_of_not_mem ha, List.count_eq_zero_of_not_mem ha2]

theorem nodup_map_of_injective {α β : Type} (f : α → β) (l : List α)
    (hf : ∀ a ∈ l, ∀ b ∈ l, f a = f b → a = b) (hnd : l.Nodup) : (l.map f).Nodup := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      simp only [List.map_cons, List.nodup_cons] at hnd ⊢
      rcases hnd with ⟨hxnot, hxsnd⟩
      constructor
      · intro hxmem
        simp only [List.mem_map] at hxmem
        rcases hxmem with ⟨y, hy, hfy⟩
        have hxy : x = y := hf x (by simp) y (by simp [hy]) hfy.symm
        subst y
        exact hxnot hy
      · exact ih (fun a ha b hb hab => hf a (by simp [ha]) b (by simp [hb]) hab) hxsnd

theorem range_count_lt (n t : Nat) :
    ((List.range n).filter (fun i => i < t)).length = min n t := by
  induction n with
  | zero => simp
  | succ n ih =>
      rw [List.range_succ, List.filter_append]
      by_cases h : n < t <;> simp [h, ih] <;> omega

theorem progVals_nodup (p : Progression) (hp : 0 < p.step) : (progVals p).Nodup := by
  unfold progVals
  apply nodup_map_of_injective
  · intro a ha b hb hab
    have hstep : (p.step : Int) ≠ 0 := by exact_mod_cast (Nat.ne_of_gt hp)
    have hmul : (a : Int) * (p.step : Int) = (b : Int) * (p.step : Int) := by omega
    have habI : (a : Int) = (b : Int) := (Int.mul_eq_mul_right_iff hstep).mp hmul
    exact_mod_cast habI
  · exact List.nodup_range

theorem range_count_between (n tlo thi : Nat) (hle : tlo ≤ thi) :
    ((List.range n).filter (fun i => tlo ≤ i && i < thi)).length = min n thi - min n tlo := by
  induction n with
  | zero => simp
  | succ n ih =>
      rw [List.range_succ, List.filter_append]
      by_cases h1 : tlo ≤ n <;> by_cases h2 : n < thi <;> simp [h1, h2, ih] <;> omega


theorem range_sum_between (n tlo thi : Nat) (f : Nat → Int) (hle : tlo ≤ thi) :
    (((List.range n).filter (fun i => tlo ≤ i && i < thi)).map f).sum =
      ((List.range (min n thi)).map f).sum - ((List.range (min n tlo)).map f).sum := by
  induction n with
  | zero => simp
  | succ n ih =>
      rw [List.range_succ, List.filter_append]
      by_cases h1 : tlo ≤ n <;> by_cases h2 : n < thi
      · simp [h1, h2]
        rw [ih]
        have hmthi : min n thi = n := Nat.min_eq_left (by omega)
        have hmtlo : min n tlo = tlo := Nat.min_eq_right (by omega)
        have hmnthi : min (n + 1) thi = n + 1 := Nat.min_eq_left (by omega)
        have hmntlo : min (n + 1) tlo = tlo := Nat.min_eq_right (by omega)
        rw [hmthi, hmtlo, hmnthi, hmntlo]
        simp [List.range_succ]
        omega
      · simp [h1, h2]
        rw [ih]
        have hnthi : min (n + 1) thi = min n thi := by omega
        have hntlo : min (n + 1) tlo = min n tlo := by omega
        rw [hnthi, hntlo]
      · simp [h1, h2]
        rw [ih]
        have hmthi : min n thi = n := Nat.min_eq_left (by omega)
        have hmtlo : min n tlo = n := Nat.min_eq_left (by omega)
        have hmnthi : min (n + 1) thi = n + 1 := Nat.min_eq_left (by omega)
        have hmntlo : min (n + 1) tlo = n + 1 := Nat.min_eq_left (by omega)
        rw [hmthi, hmtlo, hmnthi, hmntlo]
        simp [List.range_succ]
      · simp [h1, h2]
        omega

theorem ceilDiv_eq (d s : Nat) (hs : 0 < s) : d + s - 1 - (s - 1) = d := by omega

theorem countP_eq_sum_nat {α : Type} (l : List α) (p : α → Bool) :
    l.countP p = (l.map (fun x => if p x then 1 else 0)).sum := by
  induction l with
  | nil => rfl
  | cons x xs ih => by_cases h : p x <;> simp [h, ih] <;> omega

theorem pos_lt_iff (start stride i p : Nat) (hs : 0 < stride) :
    start + i * stride < p ↔ i < (p - start + stride - 1) / stride := by
  by_cases hps : p ≤ start
  · have hp0 : p - start = 0 := by omega
    have hzero : (p - start + stride - 1) / stride = 0 := by
      rw [hp0, Nat.zero_add]
      exact Nat.div_eq_of_lt (by omega)
    rw [hzero]
    omega
  · have hps' : start < p := by omega
    rw [Nat.lt_div_iff_mul_lt hs]
    have hrewrite : p - start + stride - 1 - (stride - 1) = p - start :=
      ceilDiv_eq (p - start) stride hs
    rw [hrewrite]
    omega

theorem beforePos_eq_min (a : Lane) (p : Nat) (hs : 0 < a.stride) :
    beforePos a p = min a.n ((p - a.start + a.stride - 1) / a.stride) := by
  unfold beforePos
  rfl


theorem sum_nat_mul_indicator (l : List Int) (c : Nat) (p : Int → Bool) :
    (l.map (fun v => c * (if p v then 1 else 0))).sum = c * l.countP p := by
  rw [countP_eq_sum_nat]
  induction l with
  | nil => simp
  | cons x xs ih =>
      by_cases h : p x <;> simp [h, ih, Nat.mul_add]



theorem lanePoints_filter_eq (a : Lane) (lo hi : Nat) (hs : 0 < a.stride) :
    (lanePoints a).filter (fun r => lo ≤ r.1 && r.1 < hi) =
      ((List.range a.n).filter (fun i : Nat => lo ≤ a.start + i * a.stride ∧ a.start + i * a.stride < hi)).map
        (fun i : Nat => (a.start + i * a.stride, a.base + (i : Int) * a.step)) := by
  unfold lanePoints
  simpa using (map_pair_filter (List.range a.n) (fun i : Nat => a.start + i * a.stride)
    (fun i : Nat => a.base + (i : Int) * a.step) (fun p : Nat => lo ≤ p && p < hi))

theorem reverse_range_perm (n : Nat) :
    ((List.range n).map (fun q : Nat => n - 1 - q)).Perm (List.range n) := by
  have hnod : ((List.range n).map (fun q : Nat => n - 1 - q)).Nodup := by
    apply nodup_map_of_injective
    · intro a ha b hb hab
      have ha' : a < n := List.mem_range.mp ha
      have hb' : b < n := List.mem_range.mp hb
      omega
    · exact List.nodup_range
  exact (List.perm_ext_iff_of_nodup hnod List.nodup_range).mpr (by
    intro x
    simp only [List.mem_map, List.mem_range]
    constructor
    · rintro ⟨q, hq, rfl⟩
      omega
    · intro hx
      refine ⟨n - 1 - x, by omega, ?_⟩
      have hxle : x ≤ n - 1 := by omega
      exact Nat.sub_sub_self hxle)

theorem contains_dvd (a : Progression) (v : Int) (h : contains a v = true) :
    (a.step : Int) ∣ v - a.lo := by
  obtain ⟨k, _, hval⟩ := (contains_iff_mem a v).mp h
  unfold progVal at hval
  refine ⟨(k : Int), ?_⟩
  grind

theorem contains_prog_one (lo : Int) (k : Nat) (hk : k ≤ 1) (v : Int) :
    contains ⟨lo, 1, k⟩ v = true ↔ 0 < k ∧ v = lo := by
  rw [contains_iff_mem]
  constructor
  · rintro ⟨i, hi, hv⟩
    unfold progVal at hv
    change i < k at hi
    have hi0 : i = 0 := by omega
    have hkpos : 0 < k := by omega
    subst i
    simp only [Int.ofNat_zero, Int.zero_mul, Int.add_zero] at hv
    exact ⟨hkpos, hv⟩
  · rintro ⟨hk, hv⟩
    subst v
    exact ⟨0, hk, by simp [progVal]⟩


theorem laneVals_perm_progVals (a : Lane) :
    (laneVals a).Perm (progVals (values a)) := by
  unfold laneVals progVals
  by_cases hzero : a.step = 0
  · have hv : values a = ⟨a.base, 0, a.n⟩ := by simp [values, hzero]
    rw [hv]
    have heq : (List.range a.n).map (fun q : Nat => a.base + (q : Int) * a.step) =
        (List.range a.n).map (fun i : Nat => a.base + (i : Int) * (0 : Int)) := by
      apply List.map_congr_left
      intro q hq
      simp [hzero]
    rw [heq]
    simp
  · by_cases hpos : 0 < a.step
    · have hv : values a = ⟨a.base, a.step.natAbs, a.n⟩ := by
        unfold values
        simp [hpos, (show ¬ a.step < 0 by omega)]
      have hnat : ((a.step.natAbs : Nat) : Int) = a.step := Int.ofNat_natAbs_of_nonneg (by omega)
      rw [hv, hnat]
    · have hneg : a.step < 0 := by omega
      have hv : values a = ⟨a.base + ((a.n - 1 : Nat) : Int) * a.step, a.step.natAbs, a.n⟩ := by
        unfold values
        simp [hneg]
      have hnat : ((a.step.natAbs : Nat) : Int) = -a.step := by
        rw [← Int.natAbs_neg a.step]
        exact Int.ofNat_natAbs_of_nonneg (by omega : (0 : Int) ≤ -a.step)
      rw [hv, hnat]
      let f : Nat → Int := fun q => a.base + ((a.n - 1 - q : Nat) : Int) * a.step
      have hleft : (List.range a.n).map (fun q : Nat => a.base + (q : Int) * a.step) =
          ((List.range a.n).map (fun q : Nat => a.n - 1 - q)).map f := by
        rw [List.map_map]
        apply List.map_congr_left
        intro q hq
        dsimp [f]
        have hq' : q < a.n := List.mem_range.mp hq
        have hqle : q ≤ a.n - 1 := by omega
        have hsub : a.n - 1 - (a.n - 1 - q) = q := Nat.sub_sub_self hqle
        rw [hsub]
      have hright : (List.range a.n).map f =
          (List.range a.n).map (fun i : Nat => a.base + ((a.n - 1 : Nat) : Int) * a.step + (i : Int) * (-a.step)) := by
        apply List.map_congr_left
        intro i hi
        dsimp [f]
        have hi' : i < a.n := List.mem_range.mp hi
        have hile : i ≤ a.n - 1 := by omega
        rw [Int.ofNat_sub hile]
        grind
      change (List.map (fun q : Nat => a.base + (q : Int) * a.step) (List.range a.n)).Perm
        (List.map (fun i : Nat => a.base + ((a.n - 1 : Nat) : Int) * a.step + (i : Int) * (-a.step)) (List.range a.n))
      rw [hleft]
      rw [← hright]
      exact (reverse_range_perm a.n).map f

theorem lane_filter_indices_eq (a : Lane) (lo hi : Nat) (hs : 0 < a.stride) :
    (List.range a.n).filter (fun i : Nat => lo ≤ a.start + i * a.stride ∧ a.start + i * a.stride < hi) =
      (List.range a.n).filter (fun i : Nat =>
        (lo - a.start + a.stride - 1) / a.stride ≤ i && i < (hi - a.start + a.stride - 1) / a.stride) := by
  let thi := (hi - a.start + a.stride - 1) / a.stride
  let tlo := (lo - a.start + a.stride - 1) / a.stride
  have hiff_hi : ∀ i, a.start + i * a.stride < hi ↔ i < thi :=
    fun i => pos_lt_iff a.start a.stride i hi hs
  have hiff_lo : ∀ i, a.start + i * a.stride < lo ↔ i < tlo :=
    fun i => pos_lt_iff a.start a.stride i lo hs
  apply filter_congr_bool
  intro i _
  change decide (lo ≤ a.start + i * a.stride ∧ a.start + i * a.stride < hi) =
    decide (tlo ≤ i ∧ i < thi)
  apply decide_eq_of_iff
  constructor
  · intro h
    constructor
    · by_cases hn : tlo ≤ i
      · exact hn
      · have hitlo : i < tlo := by omega
        have hlt : a.start + i * a.stride < lo := hiff_lo i |>.mpr hitlo
        omega
    · exact hiff_hi i |>.mp h.2
  · intro h
    constructor
    · by_cases hlt : a.start + i * a.stride < lo
      · have hitlo : i < tlo := hiff_lo i |>.mp hlt
        omega
      · omega
    · exact hiff_hi i |>.mpr h.2


theorem lane_slice_count (a : Lane) (lo hi : Nat) (hle : lo ≤ hi) (hs : 0 < a.stride) :
    ((lanePoints a).filter (fun r => lo ≤ r.1 && r.1 < hi)).length = beforePos a hi - beforePos a lo := by
  rw [lanePoints_filter_eq a lo hi hs]
  simp only [List.length_map]
  rw [lane_filter_indices_eq a lo hi hs]
  apply range_count_between
  apply Nat.div_le_div_right
  omega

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

theorem countP_eq_laneValue (b : Lane) (hbs : b.step ≠ 0) (v : Int) :
    (List.range b.n).countP (fun i : Nat => v == b.base + b.step * (i : Int)) =
      if contains (values b) v then 1 else 0 := by
  by_cases hc : contains (values b) v = true
  · have hmem : v ∈ progVals (values b) := (contains_iff_progVals (values b) v).mp hc
    have hperm := laneVals_perm_progVals b
    have hmem' : v ∈ laneVals b := hperm.mem_iff.mpr hmem
    unfold laneVals at hmem'
    rcases List.mem_map.mp hmem' with ⟨i, hi, hival⟩
    have hnod : (laneVals b).Nodup := by
      rw [(laneVals_perm_progVals b).nodup_iff]
      apply progVals_nodup (values b)
      dsimp [values]
      exact Int.natAbs_pos.mpr hbs
    have hfperm : ((List.range b.n).filter (fun j : Nat => v == b.base + b.step * (j : Int))).Perm [i] := by
      have hfnod : ((List.range b.n).filter (fun j : Nat => v == b.base + b.step * (j : Int))).Nodup :=
        List.nodup_range.filter _
      exact (List.perm_ext_iff_of_nodup hfnod (by simp)).mpr (by
        intro j
        simp only [List.mem_filter, List.mem_singleton]
        constructor
        · rintro ⟨hj, hbeq⟩
          have hjv : v = b.base + b.step * (j : Int) := (beq_iff_eq.mp hbeq)
          have hiv : v = b.base + b.step * (i : Int) := by simpa [Int.mul_comm] using hival.symm
          have hi_eq : v = b.base + (i : Int) * b.step := by simpa [Int.mul_comm] using hival.symm
          have hj_eq : v = b.base + b.step * (j : Int) := beq_iff_eq.mp hbeq
          have hcancel : (i : Int) * b.step = b.step * (j : Int) := by
            calc
              (i : Int) * b.step = b.base + (i : Int) * b.step - b.base := by omega
              _ = v - b.base := by rw [hi_eq]
              _ = b.base + b.step * (j : Int) - b.base := by rw [hj_eq]
              _ = b.step * (j : Int) := by omega
          have hmul : (j : Int) * b.step = (i : Int) * b.step := by simpa [Int.mul_comm] using hcancel.symm
          have hstep : b.step ≠ 0 := hbs
          exact_mod_cast (Int.mul_eq_mul_right_iff hstep).mp hmul
        · intro hji
          subst j
          exact ⟨hi, by simpa [Int.mul_comm] using hival.symm⟩)
    rw [List.countP_eq_length_filter, hfperm.length_eq]
    simp [hc]
  · have hzero : (List.range b.n).countP (fun i : Nat => v == b.base + b.step * (i : Int)) = 0 := by
      rw [List.countP_eq_zero]
      intro i hi
      intro hbeq
      have hv' : v = b.base + b.step * (i : Int) := beq_iff_eq.mp hbeq
      apply hc
      apply (contains_iff_progVals (values b) v).mpr
      rw [← (laneVals_perm_progVals b).mem_iff]
      unfold laneVals
      exact List.mem_map.mpr ⟨i, hi, by simpa [Int.mul_comm] using hv'.symm⟩
    simp [hzero, hc]

theorem lane_slice_sum (a : Lane) (lo hi : Nat) (hle : lo ≤ hi) (hs : 0 < a.stride) :
    (((lanePoints a).filter (fun r => lo ≤ r.1 && r.1 < hi)).map Prod.snd).sum =
      partialSum a (beforePos a hi) - partialSum a (beforePos a lo) := by
  rw [lanePoints_filter_eq a lo hi hs]
  rw [List.map_map]
  change (((List.range a.n).filter (fun i : Nat => lo ≤ a.start + i * a.stride ∧ a.start + i * a.stride < hi)).map
    (fun i : Nat => a.base + (i : Int) * a.step)).sum =
      partialSum a (beforePos a hi) - partialSum a (beforePos a lo)
  let thi := (hi - a.start + a.stride - 1) / a.stride
  let tlo := (lo - a.start + a.stride - 1) / a.stride
  have htle : tlo ≤ thi := by
    dsimp [tlo, thi]
    apply Nat.div_le_div_right
    omega
  rw [lane_filter_indices_eq a lo hi hs]
  change (((List.range a.n).filter (fun i : Nat => tlo ≤ i && i < thi)).map
    (fun i : Nat => a.base + (i : Int) * a.step)).sum =
      partialSum a (beforePos a hi) - partialSum a (beforePos a lo)
  rw [range_sum_between a.n tlo thi (fun i : Nat => a.base + (i : Int) * a.step) htle]
  rw [← partialSum_eq_sum a (min a.n thi), ← partialSum_eq_sum a (min a.n tlo)]
  unfold beforePos
  rfl


theorem countP_eq_laneValue_const (b : Lane) (hbz : b.step = 0) (v : Int) :
    (List.range b.n).countP (fun i : Nat => v == b.base + b.step * (i : Int)) =
      if contains (values b) v then b.n else 0 := by
  by_cases hv : v == b.base
  · have hv' : v = b.base := beq_iff_eq.mp hv
    subst v
    have hc : contains (values b) b.base = true ↔ 0 < b.n := by
      rw [contains_iff_progVals]
      unfold progVals values
      simp [hbz]
      constructor
      · rintro ⟨k, hk⟩
        omega
      · intro hk
        exact ⟨0, hk⟩
    by_cases hn : 0 < b.n
    · have hc' : contains (values b) b.base = true := hc.mpr hn
      simp [hbz, hv, hc']
    · have hc' : contains (values b) b.base ≠ true := by simpa [hc] using hn
      have hbzero : b.n = 0 := by omega
      simp [hbz, hv, hc', hbzero]
  · have hc' : contains (values b) v ≠ true := by
      intro hh
      have hmem := (contains_iff_progVals (values b) v).mp hh
      have hmem' : v ∈ laneVals b := (laneVals_perm_progVals b).mem_iff.mpr hmem
      unfold laneVals at hmem'
      rcases List.mem_map.mp hmem' with ⟨i, hi, hival⟩
      have : v = b.base := by simpa [hbz] using hival.symm
      exact hv (by rw [this]; simp)
    simp [hbz, hv, hc']

theorem flatMap_filter_length (ls : List Lane) (p : Nat × Int → Bool) :
    ((ls.flatMap lanePoints).filter p).length =
      (ls.map (fun a => ((lanePoints a).filter p).length)).sum := by
  induction ls with
  | nil => simp [lanePoints]
  | cons a as ih => simp [List.filter_append, ih]



theorem sum_range_const_nat (m v : Nat) :
    ((List.range m).map (fun _ => v)).sum = m * v := by
  induction m with
  | zero => simp
  | succ m ih =>
      rw [show m + 1 = Nat.succ m by omega, List.range_succ, List.map_append]
      rw [List.sum_append]
      simp [ih, Nat.succ_mul]

theorem flatMap_filter_snd_sum (ls : List Lane) (p : Nat × Int → Bool) :
    (((ls.flatMap lanePoints).filter p).map Prod.snd).sum =
      (ls.map (fun a => (((lanePoints a).filter p).map Prod.snd).sum)).sum := by
  induction ls with
  | nil => simp [lanePoints]
  | cons a as ih => simp [List.filter_append, List.map_append, List.sum_append, ih]

theorem hit_step_zero (b : Lane) (v : Int) (hs : b.step = 0) :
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


theorem countP_range_unique (n : Nat) (p : Nat → Bool)
    (huniq : ∀ i j, i < n → j < n → p i = true → p j = true → i = j) :
    (List.range n).countP p = if (∃ i, i < n ∧ p i = true) then 1 else 0 := by
  induction n with
  | zero => simp
  | succ n ih =>
      rw [List.range_succ, List.countP_append]
      have htailuniq : ∀ i j, i < n → j < n → p i = true → p j = true → i = j := by
        intro i j hi hj; exact huniq i j (by omega) (by omega)
      rw [ih htailuniq]
      by_cases hpn : p n = true
      · have hnone : ¬ ∃ i, i < n ∧ p i = true := by
          rintro ⟨i, hi, hpi⟩
          have heq := huniq i n (by omega) (by omega) hpi hpn
          omega
        have hS : ∃ i, i < n+1 ∧ p i = true := ⟨n, by omega, hpn⟩
        simp [hpn, hnone, hS]
      · have hpnf : p n = false := by cases h : p n <;> simp_all
        have hiff : (∃ i, i < n+1 ∧ p i = true) ↔ (∃ i, i < n ∧ p i = true) := by
          constructor
          · rintro ⟨i, hi, hpi⟩
            have hine : i ≠ n := by
              intro heq
              subst i
              rw [hpnf] at hpi
              cases hpi
            refine ⟨i, by omega, hpi⟩
          · rintro ⟨i, hi, hpi⟩
            exact ⟨i, by omega, hpi⟩
        by_cases hnone : ∃ i, i < n ∧ p i = true
        · have hS : (∃ i, i < n+1 ∧ p i = true) := hiff.mpr hnone
          simp [hpnf, hnone, hS]
        · have hS : ¬ (∃ i, i < n+1 ∧ p i = true) := by
            intro hh
            exact hnone (hiff.mp hh)
          simp [hpnf, hnone, hS]


theorem slice_from_perm (lay : Layout) (c : Config) (lo hi : Nat) (hle : lo ≤ hi)
    (hperm : (rows lay c).Perm ((lay.lanes c).flatMap lanePoints))
    (hs : ∀ a ∈ lay.lanes c, 0 < a.stride) :
    let selected := (rows lay c).filter (fun r => lo ≤ r.1 && r.1 < hi)
    let ls := lay.lanes c
    (selected.length,(selected.map Prod.snd).sum) =
      ((ls.map (fun a => beforePos a hi - beforePos a lo)).sum,
       (ls.map (fun a => partialSum a (beforePos a hi)-partialSum a (beforePos a lo))).sum) := by
  dsimp only
  let p : Nat × Int → Bool := fun r => lo ≤ r.1 && r.1 < hi
  have hf : ((rows lay c).filter p).Perm (((lay.lanes c).flatMap lanePoints).filter p) := hperm.filter p
  apply Prod.ext
  · rw [perm_length hf, flatMap_filter_length]
    apply congrArg List.sum
    apply List.map_congr_left
    intro a ha
    exact lane_slice_count a lo hi hle (hs a ha)
  · rw [list_sum_perm (hf.map Prod.snd), flatMap_filter_snd_sum]
    apply congrArg List.sum
    apply List.map_congr_left
    intro a ha
    exact lane_slice_sum a lo hi hle (hs a ha)

theorem hit_step_ne (b : Lane) (v : Int) (hs : b.step ≠ 0) :
    hit b v = if (∃ i, i < b.n ∧ v = b.base + b.step * Int.ofNat i) then 1 else 0 := by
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
        intro hh
        exact hex (hiff.mpr hh)
      simp [hex, hex']
  · intro i j hi hj hpi hpj
    have hv1 : v = b.base + b.step * (i : Int) := beq_iff_eq.mp hpi
    have hv2 : v = b.base + b.step * (j : Int) := beq_iff_eq.mp hpj
    have hm : b.step * (i : Int) = b.step * (j : Int) := by omega
    have hsint : (b.step : Int) ≠ 0 := by exact_mod_cast hs
    have hij : (i : Int) = (j : Int) := Int.eq_of_mul_eq_mul_left hsint hm
    exact Int.ofNat_inj.mp hij

theorem not_mem_erase_self_of_nodup (a : Int) {l : List Int} (hnd : l.Nodup) :
    ¬ a ∈ l.erase a := by
  induction l with
  | nil => simp
  | cons b bs ih =>
      have hbne : ¬ b ∈ bs := (List.nodup_cons.mp hnd).1
      have hbsnd : bs.Nodup := (List.nodup_cons.mp hnd).2
      by_cases hba : b == a
      · have hbeq : b = a := beq_iff_eq.mp hba
        subst b
        rw [List.erase_cons_head]
        exact hbne
      · rw [List.erase_cons_tail hba]
        intro ha_mem
        rw [List.mem_cons] at ha_mem
        rcases ha_mem with hab | habs
        · have hbnea : b ≠ a := by intro h; apply hba; rw [h]; simp
          exact hbnea hab.symm
        · exact (ih hbsnd) habs



theorem div_eq_one_of_bounds (t p : Nat) (hp : 0 < p)
    (hge : p ≤ t) (hlt : t < 2*p) : t / p = 1 := by
  have hlt2 : t / p < 2 := (Nat.div_lt_iff_lt_mul hp).mpr hlt
  have hnle : ¬ t / p ≤ 0 := by
    intro h
    have hh := (Nat.div_le_iff_le_mul hp).mp h
    omega
  omega

theorem perm_of_mem_iff_nodup {l₁ l₂ : List Int}
    (h₁ : l₁.Nodup) (h₂ : l₂.Nodup) (hm : ∀ v, v ∈ l₁ ↔ v ∈ l₂) : l₁.Perm l₂ := by
  induction l₁ generalizing l₂ with
  | nil =>
      cases l₂ with
      | nil => exact List.Perm.nil
      | cons b bs =>
          have : b ∈ ([] : List Int) := (hm b).mpr (by simp)
          simp at this
  | cons a as ih =>
      have ha2 : a ∈ l₂ := (hm a).mp (by simp)
      have hasnd : as.Nodup := h₁.tail
      have herasend : (l₂.erase a).Nodup := h₂.erase a
      have hm' : ∀ v, v ∈ as ↔ v ∈ l₂.erase a := by
        intro v
        constructor
        · intro hv
          have hv1 : v ∈ a :: as := by simp [hv]
          have hv2 : v ∈ l₂ := (hm v).mp hv1
          have hne : v ≠ a := by
            intro heq
            subst v
            exact (List.nodup_cons.mp h₁).1 hv
          exact (List.mem_erase_of_ne hne).mpr hv2
        · intro hv
          have hv2 : v ∈ l₂ := List.mem_of_mem_erase hv
          have hv1 : v ∈ a :: as := (hm v).mpr hv2
          rw [List.mem_cons] at hv1
          rcases hv1 with hva | hvas
          · have : v = a := by simpa using hva
            subst v
            exact False.elim (not_mem_erase_self_of_nodup a h₂ hv)
          · exact hvas
      have ihperm := ih hasnd herasend hm'
      exact (List.Perm.cons a ihperm).trans (List.perm_cons_erase ha2).symm

theorem contains_of_step_zero (a : Progression) (ha : a.step = 0) (v : Int) :
    contains a v = true ↔ 0 < a.n ∧ v = a.lo := by
  rcases a with ⟨lo, st, n⟩
  simp at ha
  subst st
  simpa using (contains_const_iff lo n v)

theorem mem_lanePoints (a : Lane) (x : Nat × Int) :
    x ∈ lanePoints a ↔ ∃ q, q < a.n ∧ x = (a.start + q * a.stride, a.base + (q : Int) * a.step) := by
  unfold lanePoints
  rw [List.mem_map]
  constructor
  · rintro ⟨q, hq, hval⟩
    exact ⟨q, List.mem_range.mp hq, hval.symm⟩
  · rintro ⟨q, hq, hval⟩
    exact ⟨q, List.mem_range.mpr hq, hval.symm⟩

theorem mod_step_count (n p r : Nat) (hp : 0 < p) (hr : r < p) :
    (n - r + p - 1) / p = n / p + if r < n % p then 1 else 0 := by
  have hd := Nat.div_add_mod n p
  have hs := Nat.mod_lt n hp
  by_cases hnr : n < r
  · have hdiv : n / p = 0 := Nat.div_eq_of_lt (by omega)
    have hm : n - r + p - 1 = p - 1 := by grind
    have hnot : ¬ r < n % p := by omega
    have hpdiv : (p - 1) / p = 0 := Nat.div_eq_of_lt (Nat.sub_lt hp (by omega : 0 < 1))
    simp [hm, hdiv, hnot, hpdiv]
  · have hrn : r ≤ n := by omega
    have hsub : n - r + p - 1 = n / p * p + (n % p + p - 1 - r) := by
      grind
    rw [hsub, Nat.mul_comm (n / p) p]
    rw [Nat.mul_add_div hp (n / p) (n % p + p - 1 - r)]
    by_cases hlt : r < n % p
    · have hge : p ≤ n % p + p - 1 - r := by omega
      have hlt2 : n % p + p - 1 - r < 2 * p := by omega
      have hdiv2 : (n % p + p - 1 - r) / p = 1 := div_eq_one_of_bounds _ _ hp hge hlt2
      simp [hlt, hdiv2]
    · have hle : n % p ≤ r := by omega
      have hlt2 : n % p + p - 1 - r < p := by omega
      have hdiv2 : (n % p + p - 1 - r) / p = 0 := Nat.div_eq_of_lt hlt2
      simp [hlt, hdiv2]

theorem lanePoints_nodup (a : Lane) (hs : 0 < a.stride) : (lanePoints a).Nodup := by
  unfold lanePoints
  apply nodup_map_of_injective
  · intro i hi j hj h
    have hfst := congrArg Prod.fst h
    have hmul : i * a.stride = j * a.stride := Nat.add_left_cancel hfst
    exact Nat.eq_of_mul_eq_mul_right hs hmul
  · exact List.nodup_range

theorem length_filterMap_isSome {α β : Type} (l : List α) (f : α → Option β) :
    (l.filterMap f).length = (l.filter (fun x => (f x).isSome)).length := by
  induction l with
  | nil => simp
  | cons x xs ih => cases hfx : f x <;> simp [ih, hfx]

theorem succ_mod_step (n p : Nat) (hp : 0 < p) :
    (n + 1) % p = if n % p + 1 < p then n % p + 1 else 0 := by
  by_cases hp1 : p = 1
  · subst p
    have hm : n % 1 = 0 := by
      have := Nat.mod_lt n (by omega : 0 < 1)
      omega
    simp [hm]
  · have hp' : 1 < p := by omega
    have h1 : (n + 1) % p = (n % p + 1 % p) % p := Nat.add_mod n 1 p
    have h1p : 1 % p = 1 := Nat.mod_eq_of_lt hp'
    rw [h1, h1p]
    by_cases h : n % p + 1 < p
    · rw [Nat.mod_eq_of_lt h]
      simp [h]
    · have heq : n % p + 1 = p := by
        have hs := Nat.mod_lt n hp
        omega
      rw [heq, Nat.mod_self]
      simp [h]

theorem list_sum_perm_nat {l₁ l₂ : List Nat} (p : l₁.Perm l₂) : l₁.sum = l₂.sum := by
  induction p with
  | nil => rfl
  | cons a p ih => simpa using ih
  | swap a b l => simp; omega
  | trans p₁ p₂ ih₁ ih₂ => rw [ih₁, ih₂]

theorem succ_div_step (n p : Nat) (hp : 0 < p) :
    (n + 1) / p = n / p + if n % p + 1 < p then 0 else 1 := by
  have hd := Nat.div_add_mod n p
  have hs := Nat.mod_lt n hp
  by_cases h : n % p + 1 < p
  · have hEq : n + 1 = p * (n / p) + (n % p + 1) := by grind
    rw [hEq, Nat.mul_add_div hp (n / p) (n % p + 1), Nat.div_eq_of_lt h]
    simp [h]
  · have heq : n % p + 1 = p := by omega
    have hEq : n + 1 = p * (n / p + 1) := by grind
    rw [hEq, Nat.mul_comm p (n / p + 1), Nat.mul_div_left _ hp]
    simp [h]


theorem range_filter_mod_eq (n p r : Nat) (hp : 0 < p) (hr : r < p) :
    (List.range n).filter (fun i => i % p == r) =
      (List.range ((n - r + p - 1) / p)).map (fun q => r + q * p) := by
  induction n with
  | zero =>
      have hm : (0 - r + p - 1) / p = 0 := by
        have : 0 - r + p - 1 = p - 1 := by omega
        rw [this, Nat.div_eq_of_lt (Nat.sub_lt hp (by omega : 0 < 1))]
      have hpdiv : (p - 1) / p = 0 := Nat.div_eq_of_lt (Nat.sub_lt hp (by omega : 0 < 1))
      simp [hm, hpdiv]
  | succ n ih =>
      rw [List.range_succ, List.filter_append, ih]
      rw [mod_step_count n p r hp hr, mod_step_count (n+1) p r hp hr]
      rw [succ_mod_step n p hp, succ_div_step n p hp]
      by_cases hn : n % p == r
      · have hnp : n % p = r := Nat.eq_of_beq_eq_true hn
        have hltold : ¬ r < n % p := by omega
        have htail : List.map (fun q => r + q * p) (List.range (n / p)) ++ [n] =
            List.map (fun q => r + q * p) (List.range (n / p + 1)) := by
          rw [show n / p + 1 = Nat.succ (n / p) by omega, List.range_succ, List.map_append]
          simp
          have hd := Nat.div_add_mod n p
          rw [Nat.mul_comm p (n / p)] at hd
          have hval : r + n / p * p = n := by omega
          rw [hval]
        by_cases hs : r + 1 < p
        · have hltnew : r < r + 1 := by omega
          simp [hn, hltold, hnp, hs, hltnew]
          exact htail
        · have hltnew : ¬ r < 0 := by omega
          simp [hn, hltold, hnp, hs, hltnew]
          exact htail
      · have hne0 : n % p ≠ r := by intro he; exact hn (by rw [he]; simp)
        have hltold : r < n % p ∨ n % p < r := by
          by_cases hrlt : r < n % p
          · exact Or.inl hrlt
          · right; omega
        by_cases h : n % p + 1 < p
        · rcases hltold with hlt | hgt
          · have hltnew : r < n % p + 1 := by omega
            simp [hn, h, hlt, hltnew]
          · have hltnew : ¬ r < n % p + 1 := by omega
            have hnlt : ¬ r < n % p := by omega
            simp [hn, h, hnlt, hltnew]
        · have hne : n % p ≠ r := by intro he; exact hn (by rw [he]; simp)
          have heq : n % p + 1 = p := by
            have hs' := Nat.mod_lt n hp
            omega
          have hlt : r < n % p := by omega
          have hltnew : ¬ r < 0 := by omega
          simp [hn, h, hlt, hltnew]


theorem sum_map_zero (l : List Nat) : (l.map (fun _ => (0 : Int))).sum = 0 := by
  induction l <;> simp [*]

theorem tile_even_iff (w i : Nat) (hw : 0 < w) :
    ((i / w) % 2 == 0) = (i % (2 * w) < w) := by
  have h2w : 0 < 2 * w := by omega
  let q := i / (2 * w)
  let r := i % (2 * w)
  have hdecomp : i = 2 * w * q + r := by
    dsimp [q, r]
    exact (Nat.div_add_mod i (2 * w)).symm
  have hdivbase : (2 * w * q + r) / w = 2 * q + r / w := by
    rw [Nat.add_comm]
    have hmul : r + 2 * w * q = r + w * (2 * q) := by grind
    rw [hmul, Nat.add_mul_div_left _ _ hw]
    omega
  have hdiv : i / w = 2 * q + r / w := by rw [hdecomp, hdivbase]
  have hmoddiv : (i / w) % 2 = (r / w) % 2 := by
    rw [hdiv, Nat.add_comm, Nat.add_mul_mod_self_left]
  have hrlt : r < 2 * w := by dsimp [r]; exact Nat.mod_lt i h2w
  have hqle : r / w ≤ 1 := by
    apply (Nat.div_le_iff_le_mul hw).mpr
    omega
  have hqmod : (r / w) % 2 = r / w := Nat.mod_eq_of_lt (by omega)
  rw [hmoddiv, hqmod]
  by_cases hlt : r < w
  · have hz : r / w = 0 := Nat.div_eq_of_lt hlt
    simp [hz]
    simpa [r] using hlt
  · have hge : w ≤ r := by omega
    have hlt2 : r / w < 2 := (Nat.div_lt_iff_lt_mul hw).mpr (by omega)
    have hge1 : 1 ≤ r / w := (Nat.le_div_iff_mul_le hw).mpr (by simpa using hge)
    have hone : r / w = 1 := by omega
    simp [hone]
    simpa [r] using hge

theorem min_succ_right (w r : Nat) (h : r + 1 < 2 * w) :
    min w (r + 1) = min w r + if r < w then 1 else 0 := by
  by_cases hr : r < w
  · by_cases hrw : r + 1 < w
    · have h1 : min w r = r := Nat.min_eq_right (by omega)
      have h2 : min w (r+1) = r+1 := Nat.min_eq_right (by omega)
      simp [hr, h1, h2]
    · have heq : r + 1 = w := by omega
      have h1 : min w r = r := Nat.min_eq_right (by omega)
      have h2 : min w (r+1) = w := Nat.min_eq_left (by omega)
      simp [hr, h1, h2, heq]
  · have h1 : min w r = w := Nat.min_eq_left (by omega)
    have h2 : min w (r+1) = w := Nat.min_eq_left (by omega)
    simp [hr, h1, h2]

theorem sum_update (p r0 : Nat) (hr0 : r0 < p) (s : Nat → Int) (v : Int) :
    ((List.range p).map (fun r => if r == r0 then v + s r else s r)).sum =
      v + ((List.range p).map s).sum := by
  induction p generalizing r0 s v with
  | zero => omega
  | succ p ih =>
      rw [show p + 1 = Nat.succ p by omega, List.range_succ, List.map_append, List.sum_append,
        List.map_append, List.sum_append]
      simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil]
      by_cases heq : p = r0
      · have hb : p == r0 := by rw [heq]; simp
        rw [if_pos hb]
        have hpref : (List.range p).map (fun r => if r == r0 then v + s r else s r) =
            (List.range p).map s := by
          apply List.map_congr_left
          intro r hr
          have hrlt : r < p := List.mem_range.mp hr
          have hne : ¬ r == r0 := by rw [beq_iff_eq]; omega
          simp [hne]
        rw [hpref]
        omega
      · have hb : ¬ (p == r0) := by rw [beq_iff_eq]; exact heq
        rw [if_neg hb]
        have hlt : r0 < p := by omega
        rw [ih r0 hlt s v]
        omega

theorem count_tiles (n w : Nat) (hw : 0 < w) :
    ((List.range n).filter (fun i => i % (2 * w) < w)).length =
      (n / (2 * w)) * w + min w (n % (2 * w)) := by
  induction n with
  | zero => simp
  | succ n ih =>
      rw [List.range_succ, List.filter_append, List.length_append, ih]
      rw [succ_div_step n (2*w) (by omega), succ_mod_step n (2*w) (by omega)]
      have hrem : n % (2*w) < 2*w := Nat.mod_lt n (by omega)
      by_cases hlt : n % (2*w) + 1 < 2*w
      · simp [hlt]
        rw [min_succ_right w (n % (2*w)) hlt]
        by_cases hr : n % (2*w) < w
        · have hnew : n % (2*w) + 1 < w ∨ n % (2*w) + 1 = w := by omega
          rcases hnew with hnew | heq
          · simp [hr, hnew]
            grind
          · simp [hr, heq]
            grind
        · have hwle : w ≤ n % (2*w) := by omega
          have hnot : ¬ n % (2*w) + 1 < w := by omega
          simp [hr, hnot]
      · have hmin0 : min w (n % (2*w)) = w := by
          apply Nat.min_eq_left
          omega
        have hnot : ¬ n % (2*w) < w := by omega
        simp [hlt, hnot, hmin0]
        have hmul : (n / (2*w) + 1) * w = n / (2*w) * w + w := by
          rw [Nat.add_mul, Nat.one_mul]
        rw [hmul]


theorem striped_sum_partition (p : Nat) (hp : 0 < p) (F : Nat → Int) :
    ∀ xs : List Nat, (xs.map F).sum =
      ((List.range p).map (fun r => ((xs.filter (fun i => i % p == r)).map F).sum)).sum := by
  intro xs
  induction xs with
  | nil =>
      rw [List.map_nil, List.sum_nil]
      exact (sum_map_zero (List.range p)).symm
  | cons x xs ih =>
      rw [List.map_cons, List.sum_cons, ih]
      rw [← sum_update p (x % p) (Nat.mod_lt x hp)]
      apply congrArg List.sum
      apply List.map_congr_left
      intro r hr
      by_cases h : x % p == r
      · have h' : x % p = r := Nat.eq_of_beq_eq_true h
        simp [h, h']
      · have h' : x % p ≠ r := by intro e; exact h (by rw [e]; simp)
        simp [h']
        intro hrx
        exact (h' hrx.symm).elim


theorem perm_sum_nat {l₁ l₂ : List Nat} (p : l₁.Perm l₂) : l₁.sum = l₂.sum := by
  induction p with
  | nil => rfl
  | cons a p ih => simpa using ih
  | swap a b l => simp; omega
  | trans p₁ p₂ ih₁ ih₂ => rw [ih₁, ih₂]



theorem stripedValue_residue (p : Nat) (hp : 0 < p) (make : Nat → Int × Int)
    (r q : Nat) (hr : r < p) :
    stripedValue p make (r + q * p) =
      (make r).1 + (make r).2 * (q : Int) := by
  unfold stripedValue
  have hmod : (r + q * p) % p = r := by
    rw [Nat.add_mul_mod_self_right]
    exact Nat.mod_eq_of_lt hr
  have hdiv : (r + q * p) / p = q := by
    rw [Nat.mul_comm q p, Nat.add_mul_div_left r q hp, Nat.div_eq_of_lt hr]
    simp
  rw [hmod, hdiv]

theorem striped_sum (p : Nat) (hp : 0 < p) (n : Nat) (make : Nat → Int × Int)
    (g : Nat → Int → Int) :
    ((List.range n).map (fun i => g i (stripedValue p make i))).sum =
      ((List.range p).map (fun r =>
        let (z, d) := make r
        ((List.range ((n - r + p - 1) / p)).map (fun q => g (r + q*p) (z + d*(q:Int)))).sum)).sum := by
  rw [striped_sum_partition p hp (fun i => g i (stripedValue p make i)) (List.range n)]
  apply congrArg List.sum
  apply List.map_congr_left
  intro r hr
  have hrp : r < p := List.mem_range.mp hr
  rw [range_filter_mod_eq n p r hp hrp]
  simp only [List.map_map, Function.comp_apply]
  apply congrArg List.sum
  apply List.map_congr_left
  intro q hq
  change g (r + q * p) (stripedValue p make (r + q * p)) =
    g (r + q * p) ((make r).1 + (make r).2 * (q : Int))
  rw [stripedValue_residue p hp make r q hrp]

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

theorem sum_map_zero_nat (l : List Nat) : (l.map (fun _ => (0 : Nat))).sum = 0 := by
  induction l <;> simp [*]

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






theorem progList_nodup (p : Progression) (hp : 0 < p.step) : (progList p).Nodup := by
  unfold progList
  apply nodup_map_of_injective _ _ _ List.nodup_range
  intro i _ j _ he
  unfold progVal at he
  have hmul : (i : Int) * (p.step : Int) = (j : Int) * (p.step : Int) := by omega
  have hij : (i : Int) = (j : Int) :=
    Int.eq_of_mul_eq_mul_right (by exact_mod_cast (Nat.ne_of_gt hp)) hmul
  exact_mod_cast hij

theorem sum_update_nat : ∀ (p r0 : Nat), r0 < p → ∀ (s : Nat → Nat) (v : Nat),
    ((List.range p).map (fun r => if r == r0 then v + s r else s r)).sum =
      v + ((List.range p).map s).sum := by
  intro p
  induction p with
  | zero => intro r0 h; omega
  | succ p ih =>
      intro r0 hr0 s v
      rw [show p + 1 = Nat.succ p by omega, List.range_succ, List.map_append, List.sum_append,
        List.map_append, List.sum_append]
      simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil]
      by_cases heq : p = r0
      · have hb : p == r0 := by rw [heq]; simp
        rw [if_pos hb]
        have hpref : (List.range p).map (fun r => if r == r0 then v + s r else s r) =
            (List.range p).map s := by
          apply List.map_congr_left
          intro r hr
          have hrlt : r < p := List.mem_range.mp hr
          have hne : ¬ r == r0 := by rw [beq_iff_eq]; omega
          simp [hne]
        rw [hpref]
        omega
      · have hb : ¬ (p == r0) := by rw [beq_iff_eq]; exact heq
        rw [if_neg hb]
        have hlt : r0 < p := by omega
        rw [ih r0 hlt s v]
        omega

theorem striped_sum_partition_nat (p : Nat) (hp : 0 < p) (F : Nat → Nat) :
    ∀ xs : List Nat, (xs.map F).sum =
      ((List.range p).map (fun r => ((xs.filter (fun i => i % p == r)).map F).sum)).sum := by
  intro xs
  induction xs with
  | nil =>
      rw [List.map_nil, List.sum_nil]
      exact (sum_map_zero_nat (List.range p)).symm
  | cons x xs ih =>
      rw [List.map_cons, List.sum_cons, ih]
      rw [← sum_update_nat p (x % p) (Nat.mod_lt x hp)]
      apply congrArg List.sum
      apply List.map_congr_left
      intro r hr
      by_cases h : x % p == r
      · have h' : x % p = r := Nat.eq_of_beq_eq_true h
        simp [h, h']
      · have h' : x % p ≠ r := by intro e; exact h (by rw [e]; simp)
        simp [h']
        intro hrx
        exact (h' hrx.symm).elim

theorem nodup_filter' {α : Type} (l : List α) (p : α → Bool) (hl : l.Nodup) :
    (l.filter p).Nodup := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      rcases List.nodup_cons.mp hl with ⟨hx, hxs⟩
      by_cases hp : p x
      · simp [hp]
        exact ⟨hx, ih hxs⟩
      · simp [hp]
        exact ih hxs

theorem striped_sum_nat (p : Nat) (hp : 0 < p) (n : Nat) (make : Nat → Int × Int)
    (F : Int → Nat) :
    ((List.range n).map (fun i => F (stripedValue p make i))).sum =
      ((List.range p).map (fun r =>
        let (z, d) := make r
        ((List.range ((n - r + p - 1) / p)).map (fun q : Nat => F (z + d*(q:Int)))).sum)).sum := by
  rw [striped_sum_partition_nat p hp (fun i => F (stripedValue p make i)) (List.range n)]
  apply congrArg List.sum
  apply List.map_congr_left
  intro r hr
  have hrp : r < p := List.mem_range.mp hr
  rw [range_filter_mod_eq n p r hp hrp]
  simp only [List.map_map]
  apply congrArg List.sum
  apply List.map_congr_left
  intro q hq
  change F (stripedValue p make (r + q * p)) = F ((make r).1 + (make r).2 * (q : Int))
  rw [stripedValue_residue p hp make r q hrp]



theorem filter_map_indices {α β : Type} (l : List α) (f : α → β) (p : β → Bool) :
    (l.map f).filter p = (l.filter (fun x => p (f x))).map f := by
  induction l with
  | nil => rfl
  | cons x xs ih => by_cases h : p (f x) <;> simp [h, ih]



theorem range_filter_beq (n k : Nat) :
    (List.range n).filter (fun i => i == k) = if k < n then [k] else [] := by
  induction n with
  | zero => simp
  | succ n ih =>
      rw [List.range_succ, List.filter_append, ih]
      by_cases hk : k = n
      · subst k
        simp
      · have hnk : n ≠ k := by omega
        by_cases hkn : k < n
        · simp [hk, hnk, hkn]
          omega
        · have hgt : n < k := by omega
          simp [hk, hnk, hkn, hgt]
          omega


theorem rows_range_map (lay : Layout) (c : Config) (f : Nat → Int)
    (h : ∀ i, i < c.n → lay.read c i = some (f i)) :
    rows lay c = (List.range c.n).map (fun i => (i, f i)) := by
  unfold rows
  exact range_filterMap_all c.n (fun i => (lay.read c i).map (fun v => (i, v)))
    (fun i => (i, f i)) (by intro i hi; simp [h i hi])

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

theorem flatMap_congr_left {α β : Type} (l : List α) (f g : α → List β)
    (h : ∀ a ∈ l, f a = g a) : l.flatMap f = l.flatMap g := by
  induction l with
  | nil => rfl
  | cons a as ih => simp [h a (by simp), ih (fun x hx => h x (by simp [hx]))]



theorem laneValues_perm (a : Lane) (ha : a.step ≠ 0) :
    ((List.range a.n).map (fun i : Nat => a.base + (i : Int) * a.step)).Perm (progList (values a)) := by
  have hnod1 : ((List.range a.n).map (fun i : Nat => a.base + (i : Int) * a.step)).Nodup := by
    exact List.Pairwise.map (R := fun i j : Nat => i ≠ j) (S := fun x y : Int => x ≠ y)
      (fun i : Nat => a.base + (i : Int) * a.step)
      (fun i j hij he => by
        have hmul : (i : Int) * a.step = (j : Int) * a.step := by omega
        have hji : (i : Int) = (j : Int) := Int.eq_of_mul_eq_mul_right ha hmul
        exact hij (by exact_mod_cast hji)) List.nodup_range
  have hnod2 : (progList (values a)).Nodup := by
    apply progList_nodup
    change 0 < a.step.natAbs
    exact Int.natAbs_pos.mpr ha
  exact (List.perm_ext_iff_of_nodup hnod1 hnod2).mpr (by
    intro v
    rw [mem_progList, contains_values_lane]
    rw [List.mem_map]
    constructor
    · rintro ⟨i, hi, hv⟩
      exact ⟨i, List.mem_range.mp hi, hv.symm⟩
    · rintro ⟨i, hi, hv⟩
      exact ⟨i, List.mem_range.mpr hi, hv.symm⟩)

theorem sum_range_trunc (f : Nat → Nat) (k p : Nat) (hk : k ≤ p) :
    ((List.range p).map (fun r => if r < k then f r else 0)).sum = ((List.range k).map f).sum := by
  obtain ⟨d, rfl⟩ := Nat.exists_eq_add_of_le hk
  rw [List.range_add, List.map_append, List.sum_append]
  have hzero : ((List.map (fun x => k + x) (List.range d)).map
      (fun r => if r < k then f r else 0)).sum = 0 := by
    rw [show (List.map (fun x => k + x) (List.range d)).map (fun r => if r < k then f r else 0) =
        (List.map (fun x => k + x) (List.range d)).map (fun _ => 0) by
      apply List.map_congr_left
      intro r hr
      simp only [List.mem_map, List.mem_range] at hr
      rcases hr with ⟨x, hx, rfl⟩
      by_cases hlt : k + x < k
      · omega
      · simp [hlt]]
    apply sum_map_zero_nat
  rw [hzero]
  simp only [Nat.add_zero]
  apply congrArg List.sum
  apply List.map_congr_left
  intro r hr
  have hrlt : r < k := List.mem_range.mp hr
  simp [hrlt]

theorem sum_map_mul_left_nat {α : Type} (l : List α) (c : Nat) (f : α → Nat) :
    (l.map (fun x => c * f x)).sum = c * (l.map f).sum := by
  induction l with
  | nil => simp
  | cons x xs ih => simp [ih, Nat.mul_add]




theorem laneVal_list_nodup (a : Lane) (ha : a.step ≠ 0) :
    ((List.range a.n).map (fun i => laneVal a i)).Nodup := by
  unfold List.Nodup
  refine List.Pairwise.map (fun i : Nat => laneVal a i) ?_ List.nodup_range
  intro i j hij heq
  unfold laneVal at heq
  have hm : (a.step : Int) * (i : Int) = (a.step : Int) * (j : Int) := by grind
  have hsint : (a.step : Int) ≠ 0 := by exact_mod_cast ha
  have hcast : (i : Int) = (j : Int) := Int.eq_of_mul_eq_mul_left hsint hm
  exact hij (by exact_mod_cast hcast)



theorem sum_map_ite_zero_nat {α : Type} (l : List α) (p : α → Bool) (f : α → Nat) :
    ((l.filter p).map f).sum = (l.map (fun x => if p x then f x else 0)).sum := by
  induction l with
  | nil => simp
  | cons x xs ih => by_cases h : p x <;> simp [h, ih]


theorem laneVal_mem_values (a : Lane) (v : Int) :
    v ∈ ((List.range a.n).map (fun i => laneVal a i)) ↔ contains (values a) v = true := by
  rw [List.mem_map, contains_iff_mem]
  unfold progMem progVal
  constructor
  · rintro ⟨i, hiMem, hv⟩
    have hi : i < a.n := List.mem_range.mp hiMem
    by_cases hneg : a.step < 0
    · have habsint : (a.step.natAbs : Int) = -a.step := by
        rw [← Int.natAbs_neg a.step]
        exact Int.natAbs_of_nonneg (by omega)
      simp only [values, if_pos hneg]
      let k := a.n - 1 - i
      have hk : k < a.n := by dsimp [k]; omega
      refine ⟨k, hk, ?_⟩
      rw [habsint]
      dsimp [k]
      have hcast : (((a.n - 1 - i : Nat) : Int)) = ((a.n - 1 : Nat) : Int) - (i : Int) := by
        have hi' : i ≤ a.n - 1 := by omega
        omega
      rw [hcast]
      unfold laneVal at hv
      grind
    · have hnonneg : 0 ≤ a.step := by omega
      have habsint : (a.step.natAbs : Int) = a.step := by
        rw [Int.natAbs_of_nonneg hnonneg]
      simp only [values, if_neg hneg]
      refine ⟨i, hi, ?_⟩
      rw [habsint]
      unfold laneVal at hv
      simpa [Int.mul_comm] using hv.symm
  · rintro ⟨k, hk, hval⟩
    by_cases hneg : a.step < 0
    · have habsint : (a.step.natAbs : Int) = -a.step := by
        rw [← Int.natAbs_neg a.step]
        exact Int.natAbs_of_nonneg (by omega)
      simp only [values, if_pos hneg] at hval
      rw [habsint] at hval
      change k < a.n at hk
      let i := a.n - 1 - k
      have hi : i < a.n := by dsimp [i]; omega
      refine ⟨i, List.mem_range.mpr hi, ?_⟩
      unfold laneVal
      dsimp [i]
      have hcast : (((a.n - 1 - k : Nat) : Int)) = ((a.n - 1 : Nat) : Int) - (k : Int) := by
        have hk' : k ≤ a.n - 1 := by omega
        omega
      rw [hcast]
      grind
    · have hnonneg : 0 ≤ a.step := by omega
      have habsint : (a.step.natAbs : Int) = a.step := by
        rw [Int.natAbs_of_nonneg hnonneg]
      simp only [values, if_neg hneg] at hval
      rw [habsint] at hval
      refine ⟨k, List.mem_range.mpr hk, ?_⟩
      unfold laneVal
      simpa [Int.mul_comm] using hval.symm

theorem width_pos (c : Config) : 0 < width c := by dsimp [width]; omega

theorem countP_lane_values (b : Lane) (v : Int) :
    (List.range b.n).countP (fun j : Nat => v == b.base + (j : Int) * b.step) =
      if b.step == 0 then (if v == b.base then b.n else 0)
      else (if contains (values b) v then 1 else 0) := by
  by_cases hb0 : b.step = 0
  · rw [List.countP_eq_length_filter]
    by_cases hvEq : v = b.base
    · have hf : (fun j : Nat => v == b.base + (j : Int) * b.step) = (fun _ : Nat => true) := by
        funext j
        simp [hb0, hvEq]
      rw [hf, List.filter_eq_self.mpr (by intro x hx; rfl)]
      simp [hb0, hvEq]
    · have hf : (fun j : Nat => v == b.base + (j : Int) * b.step) = (fun _ : Nat => false) := by
        funext j
        simp [hb0, hvEq]
      rw [hf]
      simp [hb0, hvEq]
  · have hb0f : (b.step == 0) = false := by
      cases hb : b.step == 0 with
      | false => rfl
      | true =>
          exfalso
          apply hb0
          exact of_decide_eq_true hb
    simp [hb0f, if_false]
    by_cases hc : contains (values b) v
    · rcases (contains_values_lane b v).mp hc with ⟨j0, hj0, hvj0⟩
      have huniq : ∀ j ∈ List.range b.n,
          (v == b.base + (j : Int) * b.step) = (j == j0) := by
        intro j hj
        have hjlt : j < b.n := List.mem_range.mp hj
        by_cases heq : j = j0
        · subst j
          simp [hvj0]
        · have hne1 : v ≠ b.base + (j : Int) * b.step := by
            intro he
            have hmul : (j : Int) * b.step = (j0 : Int) * b.step := by omega
            have hji : (j : Int) = (j0 : Int) := Int.eq_of_mul_eq_mul_right hb0 hmul
            exact heq (by exact_mod_cast hji)
          rw [beq_eq_false_iff_ne.mpr hne1, beq_eq_false_iff_ne.mpr heq]
      rw [List.countP_eq_length_filter]
      rw [show (List.range b.n).filter (fun j : Nat => v == b.base + (j : Int) * b.step) =
          (List.range b.n).filter (fun j : Nat => j == j0) by
        apply filter_congr_bool
        intro j hj
        exact huniq j hj]
      rw [range_filter_beq]
      simp [hc, hj0]
    · rw [List.countP_eq_length_filter]
      rw [show (List.range b.n).filter (fun j : Nat => v == b.base + (j : Int) * b.step) = [] by
        apply List.filter_eq_nil_iff.mpr
        intro j hj he
        have heq : v = b.base + (j : Int) * b.step := of_decide_eq_true he
        exact hc ((contains_values_lane b v).mpr ⟨j, List.mem_range.mp hj, heq⟩)]
      simp [hc]

theorem sum_filter_eq_countP {α : Type} (l : List α) (p : α → Bool) (v : Nat) :
    (l.map (fun x => if p x then v else 0)).sum = (l.countP p) * v := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      by_cases h : p x
      · simp [h, ih]
        have hmul : (List.countP p xs + 1) * v = List.countP p xs * v + v := by
          rw [Nat.add_mul, Nat.one_mul]
        rw [hmul]
        grind
      · simp [h, ih]

theorem contains_values_iff (b : Lane) (v : Int) :
    contains (values b) v = true ↔ ∃ i, i < b.n ∧ v = b.base + b.step * (i : Int) := by
  rw [contains_iff_mem]
  unfold progMem progVal
  by_cases hneg : b.step < 0
  · have habsint : (b.step.natAbs : Int) = -b.step := by
      rw [← Int.natAbs_neg b.step]
      exact Int.natAbs_of_nonneg (by omega)
    simp only [values, if_pos hneg]
    constructor
    · rintro ⟨k, hk, hval⟩
      let i := b.n - 1 - k
      have hi : i < b.n := by dsimp [i]; omega
      refine ⟨i, hi, ?_⟩
      rw [habsint] at hval
      dsimp [i]
      have hcast : (((b.n - 1 - k : Nat) : Int)) = ((b.n - 1 : Nat) : Int) - (k : Int) := by
        have hkle : k ≤ b.n - 1 := by omega
        omega
      rw [hcast]
      grind
    · rintro ⟨i, hi, hval⟩
      let k := b.n - 1 - i
      have hk : k < b.n := by dsimp [k]; omega
      refine ⟨k, hk, ?_⟩
      rw [habsint]
      dsimp [k]
      have hcast : (((b.n - 1 - i : Nat) : Int)) = ((b.n - 1 : Nat) : Int) - (i : Int) := by
        have hile : i ≤ b.n - 1 := by omega
        omega
      rw [hcast]
      grind
  · have hnonneg : 0 ≤ b.step := by omega
    have habsint : (b.step.natAbs : Int) = b.step := by
      rw [Int.natAbs_of_nonneg hnonneg]
    simp only [values, if_neg hneg]
    constructor
    · rintro ⟨k, hk, hval⟩
      refine ⟨k, hk, ?_⟩
      rw [habsint] at hval
      simpa [Int.mul_comm] using hval
    · rintro ⟨i, hi, hval⟩
      refine ⟨i, hi, ?_⟩
      rw [habsint]
      simpa [Int.mul_comm] using hval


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


theorem hit_eq_contains_ne (b : Lane) (hb : b.step ≠ 0) (v : Int) :
    hit b v = if contains (values b) v = true then 1 else 0 := by
  rw [hit_step_ne b v hb]
  have hc := contains_values_iff b v
  by_cases h : contains (values b) v = true
  · have hex : ∃ i, i < b.n ∧ v = b.base + b.step*(i:Int) := hc.mp h
    simp [h, hex]
  · have hex : ¬ ∃ i, i < b.n ∧ v = b.base + b.step*(i:Int) := by
      intro hh
      exact h (hc.mpr hh)
    simp [h, hex]

theorem hit_eq_joinCount (a b : Lane) (ha : a.step = 0) :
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
      simp only [ha]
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
          by_cases hbn' : b.n = 0
          · simp [hbn', hc]
          · have hbase : b.base ≠ a.base := by
              intro heq
              apply hno
              refine ⟨0, by omega, ?_⟩
              simp [hbz, heq]
            simp [hbz, hbase, hc, hva, hvn, intersection, han]
        · rw [hit_step_ne b a.base hbz]
          simp [hbz, hno, hc]



theorem nodup_pairs_range (n : Nat) (f : Nat → Int) :
    ((List.range n).map (fun i => (i, f i))).Nodup := by
  apply List.Pairwise.map (R := fun i j : Nat => i ≠ j) (S := fun x y : Nat × Int => x ≠ y)
    (fun i : Nat => (i, f i))
    (fun i j hij he => hij (congrArg Prod.fst he)) List.nodup_range

theorem sum_filterMap_ite {α β : Type} (l : List α) (p : α → Bool) (f : α → β)
    (g : β → Nat) :
    ((l.filterMap (fun x => if p x then some (f x) else none)).map g).sum =
      ((l.filter p).map (fun x => g (f x))).sum := by
  induction l with
  | nil => simp
  | cons x xs ih => by_cases h : p x <;> simp [h, ih]

theorem fullChunks_eq_range (k w : Nat) :
    (List.range k).flatMap (fun j => (List.range w).map (fun i => j * w + i)) =
      List.range (k * w) := by
  induction k with
  | zero => simp
  | succ k ih =>
      rw [List.range_succ, List.flatMap_append, ih, List.flatMap_cons, List.flatMap_nil]
      rw [Nat.succ_mul, List.range_add, List.append_nil]



theorem bucket_lanePoints (c : Config) (j : Nat) :
    lanePoints (span c (j * width c) ((j + 1) * width c)
      (c.base + c.step * (j : Int)) 0) =
    (List.range (min c.n ((j + 1) * width c) - j * width c)).map
      (fun i => (j * width c + i, c.base + c.step * (j : Int))) := by
  unfold lanePoints span lane
  simp







theorem sum_ite_nat {α : Type} (l : List α) (p : α → Bool) (v : Nat) :
    (l.map (fun x => if p x then v else 0)).sum = v * (l.filter p).length := by
  induction l with
  | nil => simp
  | cons x xs ih => by_cases h : p x <;> simp [h, ih, Nat.mul_add] <;> omega











theorem sum_map_const_nat {α : Type} (l : List α) (v : Nat) :
    (l.map (fun _ => v)).sum = l.length * v := by
  induction l with
  | nil => simp
  | cons x xs ih => simp [ih, Nat.succ_mul]; omega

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

theorem sum_filter_const_int {α : Type} (l : List α) (p : α → Bool) (v : Int) :
    ((l.filter p).map (fun _ => v)).sum = ((l.filter p).length : Int) * v := by
  induction l with
  | nil => simp
  | cons x xs ih => by_cases h : p x <;> simp [h, ih, Int.natCast_add, Int.add_mul] <;> omega

theorem sum_affine (n : Nat) (x d : Int) :
    ((List.range n).map (fun k : Nat => x + (k : Int) * d)).sum = (n : Int) * x + tri n * d := by
  induction n with
  | zero => simp [tri, TinylambOpt.ResearchGoals.PairAggregates.choose2]
  | succ n ih =>
      rw [List.range_succ, List.map_append, List.sum_append, ih]
      rw [tri_succ]
      push_cast
      grind

theorem nodup_of_length_le_one {α : Type} (l : List α) (h : l.length ≤ 1) : l.Nodup := by
  cases l with
  | nil => simp
  | cons x xs =>
      cases xs with
      | nil => simp
      | cons y ys => simp at h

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

theorem inner_align (a b : Lane) (hb : 0 < b.stride) (i : Nat) :
    ((List.range b.n).map (fun j : Nat =>
      if a.start + i * a.stride == b.start + j * b.stride then
        (a.base + (i : Int) * a.step) * (b.base + (j : Int) * b.step) else 0)).sum =
    if contains (positions b) (a.start + i * a.stride) then
      (a.base + (i : Int) * a.step) *
        (b.base + ((a.start + i * a.stride - b.start) / (b.stride : Int)) * b.step)
    else 0 := by
  let pos := a.start + i * a.stride
  by_cases hc : contains (positions b) pos
  · rcases (contains_iff_mem (positions b) pos).mp hc with ⟨j0, hj0, hv0⟩
    dsimp [progVal, positions] at hv0 hj0
    have hfilter : (List.range b.n).filter (fun j : Nat => pos == b.start + j * b.stride) = [j0] := by
      have hpred : ∀ j ∈ List.range b.n,
          (pos == b.start + j * b.stride) = (j == j0) := by
        intro j hj
        by_cases hji : j = j0
        · subst j
          have hvNat : pos = b.start + j0 * b.stride := by exact_mod_cast hv0
          simp [hvNat]
        · have hne : pos ≠ b.start + j * b.stride := by
            intro h
            have hp1 : (pos : Int) = (b.start : Int) + (j : Int) * (b.stride : Int) := by exact_mod_cast h
            have heq : (j : Int) * (b.stride : Int) = (j0 : Int) * (b.stride : Int) := by omega
            have hjj : (j : Int) = (j0 : Int) :=
              Int.eq_of_mul_eq_mul_right (by exact_mod_cast (Nat.ne_of_gt hb)) heq
            exact hji (by exact_mod_cast hjj)
          rw [beq_eq_false_iff_ne.mpr hne, beq_eq_false_iff_ne.mpr hji]
      rw [show (List.range b.n).filter (fun j : Nat => pos == b.start + j * b.stride) =
          (List.range b.n).filter (fun j : Nat => j == j0) by
        apply filter_congr_bool
        intro j hj
        exact hpred j hj]
      rw [range_filter_beq]
      simp [hj0]
    have hdiv : (pos - b.start) / (b.stride : Int) = (j0 : Int) := by
      have hv0' : pos = b.start + (j0 : Int) * (b.stride : Int) := by simpa using hv0
      have hc1 : (pos - b.start : Int) = (j0 : Int) * (b.stride : Int) := by grind
      rw [hc1, Int.mul_comm (j0 : Int) (b.stride : Int)]
      exact Int.mul_ediv_cancel_left _ (by exact_mod_cast (Nat.ne_of_gt hb))
    rw [← sum_map_ite_zero (List.range b.n) (fun j : Nat => pos == b.start + j * b.stride)
      (fun j : Nat => (a.base + (i : Int) * a.step) * (b.base + (j : Int) * b.step))]
    rw [hfilter]
    dsimp [pos] at hdiv hc ⊢
    simp [hc, hdiv]
  · have hnever : ∀ j ∈ List.range b.n, (pos == b.start + j * b.stride) = false := by
      intro j hj
      by_cases he : pos == b.start + j * b.stride
      · have heq : pos = b.start + j * b.stride := by exact_mod_cast (of_decide_eq_true he)
        exact False.elim (hc ((contains_iff_mem (positions b) pos).mpr ⟨j, List.mem_range.mp hj,
          by dsimp [progVal, positions]; exact_mod_cast heq⟩))
      · exact beq_eq_false_iff_ne.mpr (by
          intro h
          exact he (by rw [h]; simp))
    rw [show (List.range b.n).map (fun j : Nat =>
      if pos == b.start + j * b.stride then
        (a.base + (i : Int) * a.step) * (b.base + (j : Int) * b.step) else 0) =
      (List.range b.n).map (fun _ : Nat => (0 : Int)) by
      apply List.map_congr_left
      intro j hj
      simp [hnever j hj]]
    rw [show ((List.range b.n).map (fun _ : Nat => (0 : Int))).sum = 0 by induction List.range b.n <;> simp_all]
    dsimp [pos] at hc
    simp [hc]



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

theorem residue_count_eq_zero_of_ge (N r p : Nat) (hr : N ≤ r) (hp : 0 < p) :
    (N - r + p - 1) / p = 0 := by
  have hsub : N - r = 0 := by omega
  rw [hsub, Nat.zero_add]
  exact Nat.div_eq_of_lt (Nat.sub_lt hp (by omega : 0 < 1))

theorem residue_lt_of_count (N p r q : Nat) (hp : 0 < p) (hr : r < p)
    (hq : q < (N - r + p - 1) / p) : r + q * p < N := by
  by_cases hle : r ≤ N
  · have hmul : q * p < N - r + p - 1 - (p - 1) := (Nat.lt_div_iff_mul_lt hp).mp hq
    have hdiff : N - r + p - 1 - (p - 1) = N - r := by omega
    rw [hdiff] at hmul
    omega
  · have hz : (N - r + p - 1) / p = 0 := residue_count_eq_zero_of_ge N r p (by omega) hp
    omega

theorem sum_filter_compl {α : Type} (l : List α) (p : α → Bool) (f : α → Int) :
    ((l.filter p).map f).sum + ((l.filter (fun x => !p x)).map f).sum = (l.map f).sum := by
  induction l with
  | nil => simp
  | cons x xs ih => by_cases h : p x <;> simp [h, ih] <;> omega

theorem pairwise_range_rel (p : Nat) (R : Nat → Nat → Prop)
    (h : ∀ a < p, ∀ b < p, a ≠ b → R a b) : (List.range p).Pairwise R := by
  induction p with
  | zero => simp
  | succ p ih =>
      rw [show p + 1 = Nat.succ p by omega, List.range_succ, List.pairwise_append]
      refine ⟨ih (fun a ha b hb hab => h a (by omega) b (by omega) hab), by simp, ?_⟩
      intro a ha
      have ha' : a < p := List.mem_range.mp ha
      intro b hb
      have hb' : b = p := by simpa using hb
      subst b
      exact h a (by omega) p (by omega) (by omega)

theorem stripedLanes_nodup (c : Config) (p : Nat) (hp : 0 < p) (make : Nat → Int × Int) :
    ((striped c p make).flatMap lanePoints).Nodup := by
  unfold striped
  rw [List.flatMap_map]
  change List.Pairwise (fun x y : Nat × Int => x ≠ y)
    ((List.range (min p c.n)).flatMap (fun r => lanePoints (match make r with | (z, d) => lane c.n r p z d)))
  rw [List.pairwise_flatMap]
  constructor
  · intro r hr
    unfold lanePoints lane
    dsimp
    apply nodup_map_of_injective _ _ _ List.nodup_range
    intro i _ j _ he
    have hij : r + i * p = r + j * p := congrArg Prod.fst he
    exact Nat.eq_of_mul_eq_mul_left hp (by simpa [Nat.mul_comm] using Nat.add_left_cancel hij)
  · apply pairwise_range_rel (min p c.n)
    intro a ha b hb hab x hx y hy he
    have ha' : a < p := by omega
    have hb' : b < p := by omega
    cases hma : make a
    cases hmb : make b
    have hpos : x.1 = y.1 := congrArg Prod.fst he
    rcases List.mem_map.mp hx with ⟨qa, hqa, hxeq⟩
    rcases List.mem_map.mp hy with ⟨qb, hqb, hyeq⟩
    have hamod : x.1 % p = a := by
      have hx1 : x.1 = a + qa * p := by rw [← hxeq]; rfl
      rw [hx1, Nat.add_mul_mod_self_right, Nat.mod_eq_of_lt ha']
    have hbmod : y.1 % p = b := by
      have hy1 : y.1 = b + qb * p := by rw [← hyeq]; rfl
      rw [hy1, Nat.add_mul_mod_self_right, Nat.mod_eq_of_lt hb']
    exact hab (by rw [← hamod, ← hbmod, hpos])

theorem stripedRowsPerm (c : Config) (p : Nat) (hp : 0 < p)
    (make : Nat → Int × Int) (f : Nat → Int)
    (hval : ∀ i : Nat, f i = (make (i % p)).1 + (make (i % p)).2 * ((i / p : Nat) : Int)) :
    ((List.range c.n).map (fun i : Nat => (i, f i))).Perm ((striped c p make).flatMap lanePoints) := by
  have hd1 : ((List.range c.n).map (fun i : Nat => (i, f i))).Nodup := nodup_pairs_range c.n f
  have hd2 : ((striped c p make).flatMap lanePoints).Nodup := stripedLanes_nodup c p hp make
  exact (List.perm_ext_iff_of_nodup hd1 hd2).mpr (by
    intro z
    constructor
    · intro hz
      rcases List.mem_map.mp hz with ⟨i, hi, rfl⟩
      have hin : i < c.n := List.mem_range.mp hi
      have hrK : i % p < min p c.n := by
        have hrp : i % p < p := Nat.mod_lt i hp
        have hrn : i % p < c.n := by
          have hd := Nat.div_add_mod i p
          omega
        exact Nat.lt_min.mpr ⟨hrp, hrn⟩
      have hq : i / p < (c.n - i % p + p - 1) / p := by
        have hdecomp : i % p + (i / p) * p = i := by
          have hd := Nat.div_add_mod i p
          rw [Nat.mul_comm p (i / p)] at hd
          omega
        exact (pos_lt_iff (i % p) p (i / p) c.n hp).mp (by rw [hdecomp]; exact hin)
      unfold striped
      apply List.mem_flatMap.mpr
      refine ⟨lane c.n (i % p) p (make (i % p)).1 (make (i % p)).2, ?_⟩
      constructor
      · apply List.mem_map.mpr
        refine ⟨i % p, List.mem_range.mpr hrK, ?_⟩
        rfl
      · apply List.mem_map.mpr
        refine ⟨i / p, List.mem_range.mpr hq, ?_⟩
        have hdecomp : i % p + (i / p) * p = i := by
          have hd := Nat.div_add_mod i p
          rw [Nat.mul_comm p (i / p)] at hd
          omega
        dsimp [lanePoints, lane]
        simpa [hdecomp, hval, Int.mul_comm]
    · intro hz
      rcases List.mem_flatMap.mp hz with ⟨la, hla, hz⟩
      rcases List.mem_map.mp hla with ⟨r, hr, rfl⟩
      rcases List.mem_map.mp hz with ⟨q, hq, hz⟩
      have hrp : r < p := by have := List.mem_range.mp hr; omega
      have hrn : r + q * p < c.n := residue_lt_of_count c.n p r q hp hrp (List.mem_range.mp hq)
      apply List.mem_map.mpr
      refine ⟨r + q * p, List.mem_range.mpr hrn, ?_⟩
      have hmod : (r + q * p) % p = r := by
        rw [Nat.add_mul_mod_self_right, Nat.mod_eq_of_lt hrp]
      have hdiv : (r + q * p) / p = q := by
        rw [Nat.add_mul_div_right r q hp, Nat.div_eq_of_lt hrp]
        omega
      rw [hval, hmod, hdiv]
      dsimp [lanePoints, lane] at hz
      subst z
      cases hmk : make r <;> simp [hmk, Int.mul_comm])

end V1

namespace V2

def lanePoints (a : Lane) : List (Nat × Int) :=
  (List.range a.n).map (fun q : Nat => (a.start + q * a.stride, a.base + (q : Int) * a.step))


theorem choose2_succ (k : Nat) :
    TinylambOpt.ResearchGoals.PairAggregates.choose2 (k + 1) =
      TinylambOpt.ResearchGoals.PairAggregates.choose2 k + k := by
  unfold TinylambOpt.ResearchGoals.PairAggregates.choose2
  by_cases hk : k = 0
  · simp [hk]
  · have hkm1 : k + 1 - 1 = k := by omega
    rw [hkm1]
    have hmul1 : (k + 1) * k = k * k + k := by
      rw [Nat.add_mul, Nat.one_mul]
    have hmul2 : k * (k - 1) = k * k - k := by
      rw [Nat.mul_sub_left_distrib, Nat.mul_one]
    have hle : k ≤ k * k := by
      have := Nat.mul_le_mul_left k (show 1 ≤ k by omega)
      simpa using this
    have hcan : k * k - k + k = k * k := Nat.sub_add_cancel hle
    have hEq : (k + 1) * k = k * (k - 1) + 2 * k := by
      rw [hmul1, hmul2]
      omega
    rw [hEq]
    exact Nat.add_mul_div_left (k * (k - 1)) k (by decide : 0 < 2)

theorem countP_eq_sum_nat {α : Type} (l : List α) (p : α → Bool) :
    l.countP p = (l.map (fun x => if p x then 1 else 0)).sum := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      by_cases h : p x <;> simp [h, ih] <;> omega


theorem nodup_filter_bool {α : Type} (l : List α) (h : l.Nodup) (p : α → Bool) :
    (l.filter p).Nodup := by
  unfold List.Nodup at h ⊢
  exact List.Pairwise.filter p h

theorem nodup_map_of_injective {α β : Type} (l : List α) (f : α → β)
    (h : ∀ a ∈ l, ∀ b ∈ l, f a = f b → a = b) (hl : l.Nodup) : (l.map f).Nodup := by
  induction l with
  | nil => simp
  | cons a as ih =>
      simp only [List.map_cons, List.nodup_cons] at hl ⊢
      constructor
      · intro hm
        rcases List.mem_map.mp hm with ⟨b, hb, hbeq⟩
        have hab : a = b := h a (by simp) b (by simp [hb]) hbeq.symm
        exact hl.1 (by simpa [hab] using hb)
      · exact ih (fun x hx y hy hxy => h x (by simp [hx]) y (by simp [hy]) hxy) hl.2

theorem contains_const_iff (lo : Int) (n : Nat) (v : Int) :
    contains ⟨lo, 0, n⟩ v = true ↔ 0 < n ∧ v = lo := by
  unfold contains lastVal
  simp
  omega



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


theorem sum_map_zero_nat (l : List Nat) : (l.map (fun _ : Nat => (0 : Nat))).sum = 0 := by
  induction l with
  | nil => simp
  | cons x xs ih => simp [ih]

theorem sum_range_const_nat (n v : Nat) :
    ((List.range n).map (fun _ : Nat => v)).sum = n * v := by
  induction n with
  | zero => simp
  | succ n ih => rw [List.range_succ, List.map_append, List.sum_append, ih]; simp [Nat.succ_mul]

theorem sum_map_ite_zero {α : Type} (l : List α) (p : α → Bool) (f : α → Nat) :
    (l.map (fun x => if p x then f x else 0)).sum = ((l.filter p).map f).sum := by
  induction l with
  | nil => simp
  | cons x xs ih => by_cases h : p x <;> simp [h, ih]

theorem pos_lt_iff (start stride i p : Nat) (hs : 0 < stride) :
    start + i * stride < p ↔ i < (p - start + stride - 1) / stride := by
  by_cases hps : p ≤ start
  · have hp0 : p - start = 0 := by omega
    have hzero : (p - start + stride - 1) / stride = 0 := by
      rw [hp0, Nat.zero_add]
      exact Nat.div_eq_of_lt (by omega)
    rw [hzero]
    omega
  · rw [Nat.lt_div_iff_mul_lt hs]
    have hrewrite : p - start + stride - 1 - (stride - 1) = p - start := by omega
    rw [hrewrite]
    omega

end V2

namespace V3
def lanePoints (a : Lane) : List (Nat × Int) :=
  (List.range a.n).map (fun i : Nat =>
    (a.start + i * a.stride, a.base + (i : Int) * a.step))

theorem choose2_succ (k : Nat) :
    TinylambOpt.ResearchGoals.PairAggregates.choose2 (k + 1) =
      TinylambOpt.ResearchGoals.PairAggregates.choose2 k + k := by
  unfold TinylambOpt.ResearchGoals.PairAggregates.choose2
  by_cases hk : k = 0
  · simp [hk]
  · have hkm1 : k + 1 - 1 = k := by omega
    rw [hkm1]
    have hmul1 : (k + 1) * k = k * k + k := by
      rw [Nat.add_mul, Nat.one_mul]
    have hmul2 : k * (k - 1) = k * k - k := by
      rw [Nat.mul_sub_left_distrib, Nat.mul_one]
    have hle : k ≤ k * k := by
      have := Nat.mul_le_mul_left k (show 1 ≤ k by omega)
      simpa using this
    have hEq : (k + 1) * k = k * (k - 1) + 2 * k := by
      rw [hmul1, hmul2]
      omega
    rw [hEq]
    exact Nat.add_mul_div_left (k * (k - 1)) k (by decide : 0 < 2)

theorem intersection_step_pos (A B : Progression) :
    0 < (intersection A B).step := by
  unfold intersection
  by_cases h : A.n == 0 || B.n == 0
  · simp [h]
  · rw [if_neg h]
    by_cases hA : A.step == 0
    · simp [hA]
    · rw [if_neg hA]
      by_cases hB : B.step == 0
      · simp [hB]
      · rw [if_neg hB]
        by_cases hg : (B.lo - A.lo) % (A.step.gcd B.step : Int) != 0
        · simp [hg]
        · rw [if_neg hg]
          dsimp
          have hAs : 0 < A.step := Nat.pos_of_ne_zero (by simpa using hA)
          have hBs : 0 < B.step := Nat.pos_of_ne_zero (by simpa using hB)
          exact Nat.mul_pos (Nat.div_gcd_pos_of_pos_left B.step hAs) hBs


end V3

namespace V4

end V4

end TinylambOpt.ResearchProofs.SharedPairs.Pair_70d38c3a59
