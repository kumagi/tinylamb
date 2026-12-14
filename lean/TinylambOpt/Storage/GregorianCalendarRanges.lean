import Std

/-!
# Gregorian calendar bucket ranges (`Month`, `Quarter`, `CivilYear`)

Proves exact bucket-boundary and range-seek equivalence for Gregorian calendar
periods (`Month`, `Quarter`, `CivilYear`) indexed from epoch `0001-01-01` (day
numbers and period ordinals are non-negative, no implicit time zone).

Given any periodic calendar `Model` with `start 0 = 0`, `0 < bins`,
`cycleShift` (`start (i + bins) = start i + days`), and strict monotonicity
within a cycle, cycle reduction plus binary search (`fast`) locates the unique
half-open interval `[start i, start (i + 1))` containing day `d`. This yields
five verified SQL rewrite contracts for each of `Month`, `Quarter`, and
`CivilYear`:
- `locate`: `start (fast d) ≤ d < start (fast d + 1)`;
- `predicateRange`: `fast d = i ↔ start i ≤ d ∧ d < start (i + 1)` (rewriting
  truncated-date equality into a raw date range seek);
- `predecessor`: `fast (start (i + 1) - 1) = i`;
- `cyclePopulation`: sum of consecutive bucket spans telescopes to
  `start (i + n) - start i`;
- `coverBlocks`: `[fast lo, fast (hi - 1)]` is the exact minimal bucket range
  covering `[lo, hi)`.

Backs `executor/detail/columnar_tlcs_predicates.cpp:736`.
-/

namespace TinylambOpt.Storage.GregorianCalendarRanges

/-- Cumulative days before year `y` under the proleptic Gregorian calendar. -/
def years (y : Nat) : Nat :=
  365 * y + y / 4 - y / 100 + y / 400

/-- Day offset of the start of month `n` (0-indexed from `0001-01-01`). -/
def monthStart (n : Nat) : Nat :=
  let y := n / 12
  let m := n % 12
  let offsets : List Nat := [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334]
  years y + offsets[m]! + (if 2 ≤ m && years (y + 1) - years y == 366 then 1 else 0)

/-- Periodic calendar bucket model over a 400-year Gregorian cycle. -/
structure Model where
  start : Nat → Nat
  bins : Nat
  days : Nat

/-- Binary search over candidate bucket ordinals `[0, last]` within one cycle. -/
def seek (m : Model) (d last : Nat) : Nat :=
  Id.run do
    let mut lo := 0
    let mut hi := last + 1
    for _ in [:hi.log2 + 1] do
      let mid := (lo + hi) / 2
      if m.start mid ≤ d then lo := mid else hi := mid
    return lo

/-- Cycle-reduced bucket lookup for day `d`. -/
def fast (m : Model) (d : Nat) : Nat :=
  d / m.days * m.bins + seek m (d % m.days) (m.bins - 1)

/-- Length in days of bucket `i`. -/
def span (m : Model) (i : Nat) : Nat :=
  m.start (i + 1) - m.start i

/-- Translate a bucket boundary by one calendar cycle. -/
def cycleShift (m : Model) : Prop :=
  ∀ i, m.start (i + m.bins) = m.start i + m.days

/-- Cycle reduction and binary search identify the unique half-open interval. -/
def locate (m : Model) : Prop :=
  ∀ d, let i := fast m d
    m.start i ≤ d ∧ d < m.start (i + 1)

/-- Replace a truncated-date equality filter with two raw date comparisons. -/
def predicateRange (m : Model) : Prop :=
  ∀ d i, fast m d = i ↔ m.start i ≤ d ∧ d < m.start (i + 1)

/-- On the day before a boundary, the previous bucket wins. -/
def predecessor (m : Model) : Prop :=
  ∀ i, fast m (m.start (i + 1) - 1) = i

/-- Analytical cardinality of a union of consecutive whole buckets. -/
def cyclePopulation (m : Model) : Prop :=
  ∀ i n, ((List.range n).map (fun j => span m (i + j))).sum = m.start (i + n) - m.start i

/-- Minimal bucket interval covering every day of a nonempty page range. -/
def coverBlocks (m : Model) : Prop :=
  ∀ lo hi i, lo < hi →
    (fast m lo ≤ i ∧ i ≤ fast m (hi - 1) ↔ ∃ d, lo ≤ d ∧ d < hi ∧ fast m d = i)

/-! ## Elementary Gregorian arithmetic -/

theorem years400 (y k : Nat) : years (y + 400 * k) = years y + 146097 * k := by
  have h4a : (100 * k) * 4 = 400 * k := by rw [Nat.mul_assoc, Nat.mul_comm k 4, ← Nat.mul_assoc]
  have h100a : (4 * k) * 100 = 400 * k := by rw [Nat.mul_assoc, Nat.mul_comm k 100, ← Nat.mul_assoc]
  have h400a : (1 * k) * 400 = 400 * k := by rw [Nat.mul_assoc, Nat.mul_comm k 400, ← Nat.mul_assoc]
  have h4 : (y + 400 * k) / 4 = y / 4 + 100 * k := by
    rw [← h4a]; exact Nat.add_mul_div_right y (100 * k) (by omega)
  have h100 : (y + 400 * k) / 100 = y / 100 + 4 * k := by
    rw [← h100a]; exact Nat.add_mul_div_right y (4 * k) (by omega)
  have h400 : (y + 400 * k) / 400 = y / 400 + 1 * k := by
    rw [← h400a]; exact Nat.add_mul_div_right y (1 * k) (by omega)
  unfold years
  rw [h4, h100, h400, Nat.mul_add, ← Nat.mul_assoc]
  omega

theorem years401 (y : Nat) : years (y + 401) = years (y + 1) + 146097 := by
  simpa [Nat.add_assoc] using years400 (y + 1) 1

theorem years_diff_bounds (y : Nat) :
    365 ≤ years (y + 1) - years y ∧ years (y + 1) - years y ≤ 366 := by
  unfold years; omega

theorem years_strict (a b : Nat) (h : a < b) : years a < years b := by
  induction b generalizing a with
  | zero => omega
  | succ b ih =>
      have hd := years_diff_bounds b
      by_cases ha : a < b
      · exact Nat.lt_trans (ih a ha) (by omega)
      · have : a = b := by omega
        subst a; omega

theorem monthStart_of (y m : Nat) (hm : m < 12) :
    monthStart (12 * y + m) = years y + [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334][m]! +
      (if 2 ≤ m && years (y + 1) - years y == 366 then 1 else 0) := by
  unfold monthStart
  have hdiv : (12 * y + m) / 12 = y := by
    rw [Nat.add_comm (12 * y) m, Nat.add_mul_div_left m y (by omega)]
    simp [Nat.div_eq_of_lt hm]
  have hmod : (12 * y + m) % 12 = m := by
    rw [Nat.add_comm (12 * y) m, Nat.add_mul_mod_self_left]
    exact Nat.mod_eq_of_lt hm
  rw [hdiv, hmod]

private theorem month_offset_step (m : Nat) (hm : m < 11) :
    [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334][m]! + 28 ≤
      [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334][m + 1]! := by
  revert m hm
  decide

theorem monthStart_succ (n : Nat) : monthStart n < monthStart (n + 1) := by
  let y := n / 12
  let m := n % 12
  have hm : m < 12 := Nat.mod_lt n (by omega)
  have hn : n = 12 * y + m := (Nat.div_add_mod n 12).symm
  have hd := years_diff_bounds y
  by_cases h11 : m < 11
  · rw [hn, show 12 * y + m + 1 = 12 * y + (m + 1) by omega]
    rw [monthStart_of y m hm, monthStart_of y (m + 1) (by omega)]
    have hstep := month_offset_step m h11
    by_cases hleap : (years (y + 1) - years y == 366) = true
    · simp only [hleap, Bool.and_true]
      split <;> split <;> omega
    · have hf : (years (y + 1) - years y == 366) = false := by
        cases h : years (y + 1) - years y == 366 <;> simp_all
      simp only [hf, Bool.and_false, Bool.false_eq_true, ↓reduceIte]
      omega
  · have hm11 : m = 11 := by omega
    rw [hn, hm11, show 12 * y + 11 + 1 = 12 * (y + 1) + 0 by omega]
    rw [monthStart_of y 11 (by omega), monthStart_of (y + 1) 0 (by omega)]
    have h11v : [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334][11]! = 334 := by decide
    have h0v : [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334][0]! = 0 := by decide
    rw [h11v, h0v]
    split <;> split <;> omega

theorem monthStart_add_4800 (n : Nat) : monthStart (n + 4800) = monthStart n + 146097 := by
  let y := n / 12
  let m := n % 12
  have hm : m < 12 := Nat.mod_lt n (by omega)
  have hn : n = 12 * y + m := (Nat.div_add_mod n 12).symm
  rw [hn, show 12 * y + m + 4800 = 12 * (y + 400) + m by omega]
  rw [monthStart_of (y + 400) m hm, monthStart_of y m hm]
  have hy := years400 y 1
  have hy1 := years401 y
  have hdiff : years (y + 400 + 1) - years (y + 400) = years (y + 1) - years y := by
    rw [show y + 400 + 1 = y + 401 by omega, hy1, hy]; omega
  have hy' : years (y + 400) = years y + 146097 := by simpa using hy
  rw [hdiff, hy']; omega

theorem monthStart_zero : monthStart 0 = 0 := by
  unfold monthStart years; simp

theorem monthStart_mono (a b : Nat) (h : a ≤ b) : monthStart a ≤ monthStart b := by
  induction b generalizing a with
  | zero =>
      have : a = 0 := by omega
      subst a; omega
  | succ b ih =>
      by_cases ha : a ≤ b
      · exact Nat.le_trans (ih a ha) (Nat.le_of_lt (monthStart_succ b))
      · have : a = b + 1 := by omega
        subst a; omega

theorem monthStart_strict (a b : Nat) (h : a < b) : monthStart a < monthStart b := by
  have hle := monthStart_mono a (b - 1) (by omega)
  have hs := monthStart_succ (b - 1)
  rw [show b - 1 + 1 = b by omega] at hs
  omega

/-! ## Generic periodic-model binary search and contracts -/

private def seekStep (mod : Model) (d : Nat) (s : Nat × Nat) : Nat × Nat :=
  let mid := (s.1 + s.2) / 2
  if mod.start mid ≤ d then (mid, s.2) else (s.1, mid)

private def seekLoop (mod : Model) (d : Nat) : Nat → Nat × Nat → Nat × Nat
  | 0, s => s
  | k + 1, s => seekLoop mod d k (seekStep mod d s)

private theorem seekLoop_step_commute (mod : Model) (d : Nat) : ∀ (j : Nat) (s : Nat × Nat),
    seekLoop mod d j (seekStep mod d s) = seekStep mod d (seekLoop mod d j s) := by
  intro j
  induction j with
  | zero => intro s; rfl
  | succ j ih => intro s; simp only [seekLoop]; rw [ih]

private theorem forIn_seek_foldl (mod : Model) (d : Nat) : ∀ (l : List Nat) (s : Nat × Nat),
    Id.run (forIn l s (fun _ t =>
      if mod.start ((t.1 + t.2) / 2) ≤ d then pure (ForInStep.yield (((t.1 + t.2) / 2), t.2))
      else pure (ForInStep.yield (t.1, ((t.1 + t.2) / 2))))) =
      l.foldl (fun t _ =>
        if mod.start ((t.1 + t.2) / 2) ≤ d then (((t.1 + t.2) / 2), t.2)
        else (t.1, ((t.1 + t.2) / 2))) s := by
  intro l
  induction l with
  | nil => intro s; rfl
  | cons _ _ ih => intro s; by_cases h : mod.start ((s.1 + s.2) / 2) ≤ d <;> simp [h, ih]

private theorem foldl_seek_loop (mod : Model) (d : Nat) : ∀ (k : Nat) (s : Nat × Nat),
    (List.range' 0 k).foldl (fun t _ =>
      if mod.start ((t.1 + t.2) / 2) ≤ d then (((t.1 + t.2) / 2), t.2)
      else (t.1, ((t.1 + t.2) / 2))) s = seekLoop mod d k s := by
  intro k
  induction k with
  | zero => intro s; rfl
  | succ k ih =>
      intro s
      rw [show List.range' 0 (k + 1) = List.range' 0 k ++ [k] by
        rw [← List.range_eq_range', ← List.range_eq_range']; exact List.range_succ]
      rw [List.foldl_append]; simp [ih]
      exact (seekLoop_step_commute mod d k s).symm

private theorem seek_eq_loop (mod : Model) (d last : Nat) :
    seek mod d last = (seekLoop mod d ((last + 1).log2 + 1) (0, last + 1)).1 := by
  unfold seek; simp
  rw [forIn_seek_foldl, foldl_seek_loop]

private theorem seekLoop_width (mod : Model) (d : Nat) : ∀ (j : Nat) (lo hi : Nat),
    lo ≤ hi → hi ≤ mod.bins → mod.start lo ≤ d → d < mod.start hi →
    let s := seekLoop mod d j (lo, hi)
    mod.start s.1 ≤ d ∧ d < mod.start s.2 ∧ s.1 ≤ s.2 ∧ s.2 ≤ mod.bins ∧
      2 ^ j * (s.2 - s.1) ≤ (hi - lo) + 2 ^ j - 1 := by
  intro j
  induction j with
  | zero =>
      intro lo hi hlo hhi hstartlo hstarthi
      simp [seekLoop]; exact ⟨hstartlo, hstarthi, hlo, hhi⟩
  | succ j ih =>
      intro lo hi hlo hhi hstartlo hstarthi
      simp only [seekLoop]
      let mid := (lo + hi) / 2
      have hpow : 2 ^ (j + 1) = 2 * 2 ^ j := by
        simpa only [Nat.succ_eq_add_one] using Nat.pow_succ' (m := 2) (n := j)
      by_cases h : mod.start mid ≤ d
      · have hs := ih mid hi (by omega) hhi h hstarthi
        dsimp at hs
        rw [show seekStep mod d (lo, hi) = (mid, hi) by simp [seekStep, mid, h]]
        refine ⟨hs.1, hs.2.1, hs.2.2.1, hs.2.2.2.1, ?_⟩
        rw [hpow, Nat.mul_assoc]; omega
      · have hs := ih lo mid (by omega) (by omega) hstartlo (by omega)
        dsimp at hs
        rw [show seekStep mod d (lo, hi) = (lo, mid) by simp [seekStep, mid, h]]
        refine ⟨hs.1, hs.2.1, hs.2.2.1, hs.2.2.2.1, ?_⟩
        rw [hpow, Nat.mul_assoc]; omega

private theorem seek_spec (mod : Model) (h0 : mod.start 0 = 0) (hcyc : cycleShift mod)
    (hbins : 0 < mod.bins) (d : Nat) (hd : d < mod.days) :
    let i := seek mod d (mod.bins - 1)
    mod.start i ≤ d ∧ d < mod.start (i + 1) := by
  have hstartbins : mod.start mod.bins = mod.days := by simpa [h0] using hcyc 0
  rw [seek_eq_loop, show mod.bins - 1 + 1 = mod.bins by omega]
  let K := mod.bins.log2 + 1
  have hK : mod.bins < 2 ^ K := (Nat.log2_lt (by omega)).mp (by omega)
  have hp : 0 < 2 ^ K := Nat.pow_pos (by omega)
  have hwidth := seekLoop_width mod d K 0 mod.bins (by omega) (by omega)
    (by simp [h0]) (by simpa [hstartbins] using hd)
  dsimp at hwidth
  have hbound : 2 ^ K * ((seekLoop mod d K (0, mod.bins)).2 - (seekLoop mod d K (0, mod.bins)).1) ≤
      2 ^ K + 2 ^ K - 2 := Nat.le_trans hwidth.2.2.2.2 (by omega)
  have hwle2 : (seekLoop mod d K (0, mod.bins)).2 - (seekLoop mod d K (0, mod.bins)).1 ≤ 2 :=
    Nat.le_of_mul_le_mul_left (by omega : 2 ^ K * _ ≤ 2 ^ K * 2) hp
  have hwcases : (seekLoop mod d K (0, mod.bins)).2 - (seekLoop mod d K (0, mod.bins)).1 = 0 ∨
      (seekLoop mod d K (0, mod.bins)).2 - (seekLoop mod d K (0, mod.bins)).1 = 1 ∨
      (seekLoop mod d K (0, mod.bins)).2 - (seekLoop mod d K (0, mod.bins)).1 = 2 := by omega
  rcases hwcases with hw0 | hw1 | hw2
  · exfalso
    have heq : (seekLoop mod d K (0, mod.bins)).2 = (seekLoop mod d K (0, mod.bins)).1 := by omega
    rw [heq] at hwidth; omega
  · have hs2 : (seekLoop mod d K (0, mod.bins)).2 = (seekLoop mod d K (0, mod.bins)).1 + 1 := by omega
    exact ⟨hwidth.1, by simpa [hs2] using hwidth.2.1⟩
  · exfalso
    have : 2 ^ K * 2 ≤ 2 ^ K + 2 ^ K - 2 := by simpa [hw2] using hbound
    rw [Nat.mul_two] at this; omega

private theorem start_add_cycle (mod : Model) (hcyc : cycleShift mod) :
    ∀ k i, mod.start (i + k * mod.bins) = mod.start i + k * mod.days := by
  intro k
  induction k with
  | zero => intro i; simp
  | succ k ih =>
      intro i
      have h := hcyc (i + k * mod.bins)
      have hi := ih i
      rw [show i + (k + 1) * mod.bins = (i + k * mod.bins) + mod.bins by rw [Nat.succ_mul]; omega]
      rw [h, hi, Nat.succ_mul]; omega

private theorem start_cycle (mod : Model) (hcyc : cycleShift mod) (q j : Nat) :
    mod.start (q * mod.bins + j) = mod.start j + q * mod.days := by
  rw [Nat.add_comm]; exact start_add_cycle mod hcyc q j

private theorem start_mono_local (mod : Model)
    (hmono : ∀ i, i < mod.bins → mod.start i < mod.start (i + 1)) :
    ∀ a b, a ≤ b → b ≤ mod.bins → mod.start a ≤ mod.start b := by
  intro a b
  induction b generalizing a with
  | zero =>
      intro hab _
      have : a = 0 := by omega
      subst a; omega
  | succ b ih =>
      intro hab hb
      by_cases ha : a ≤ b
      · exact Nat.le_trans (ih a ha (by omega)) (Nat.le_of_lt (hmono b (by omega)))
      · have : a = b + 1 := by omega
        subst a; omega

private theorem start_strict_mono (mod : Model) (h0 : mod.start 0 = 0) (hcyc : cycleShift mod)
    (hbins : 0 < mod.bins) (hmono : ∀ i, i < mod.bins → mod.start i < mod.start (i + 1)) :
    ∀ i, mod.start i < mod.start (i + 1) := by
  intro i
  let q := i / mod.bins
  let j := i % mod.bins
  have hj : j < mod.bins := Nat.mod_lt i hbins
  have hi : i = q * mod.bins + j := by
    have := (Nat.div_add_mod i mod.bins).symm; rw [Nat.mul_comm] at this; exact this
  by_cases hj1 : j + 1 < mod.bins
  · rw [hi, show q * mod.bins + j + 1 = q * mod.bins + (j + 1) by omega]
    rw [start_cycle mod hcyc q j, start_cycle mod hcyc q (j + 1)]
    have := hmono j hj; omega
  · have hjlast : j = mod.bins - 1 := by omega
    rw [hi, hjlast, show q * mod.bins + (mod.bins - 1) + 1 = (q + 1) * mod.bins + 0 by
      rw [Nat.succ_mul]; omega]
    rw [start_cycle mod hcyc q (mod.bins - 1), start_cycle mod hcyc (q + 1) 0, h0, Nat.succ_mul]
    have htail := hmono (mod.bins - 1) (by omega)
    rw [show mod.bins - 1 + 1 = mod.bins by omega] at htail
    have hc : mod.start mod.bins = mod.days := by simpa [h0] using hcyc 0
    omega

private theorem start_mono (mod : Model) (h0 : mod.start 0 = 0) (hcyc : cycleShift mod)
    (hbins : 0 < mod.bins) (hmono : ∀ i, i < mod.bins → mod.start i < mod.start (i + 1)) :
    ∀ a b, a ≤ b → mod.start a ≤ mod.start b := by
  have hstrict := start_strict_mono mod h0 hcyc hbins hmono
  intro a b
  induction b generalizing a with
  | zero =>
      intro hab
      have : a = 0 := by omega
      subst a; omega
  | succ b ih =>
      intro hab
      by_cases ha : a ≤ b
      · exact Nat.le_trans (ih a ha) (Nat.le_of_lt (hstrict b))
      · have : a = b + 1 := by omega
        subst a; omega

theorem gen_locate (mod : Model) (h0 : mod.start 0 = 0) (hcyc : cycleShift mod)
    (hbins : 0 < mod.bins) (hmono : ∀ i, i < mod.bins → mod.start i < mod.start (i + 1)) :
    locate mod := by
  intro d
  have hpos : 0 < mod.days := by
    have h1 : 0 < mod.start 1 := by simpa [h0] using start_strict_mono mod h0 hcyc hbins hmono 0
    have hle := start_mono mod h0 hcyc hbins hmono 1 mod.bins (by omega)
    have hc : mod.start mod.bins = mod.days := by simpa [h0] using hcyc 0
    omega
  let q := d / mod.days
  let r := d % mod.days
  have hr : r < mod.days := Nat.mod_lt d hpos
  have hstartbins : mod.start mod.bins = mod.days := by simpa [h0] using hcyc 0
  have hd : d = q * mod.days + r := by
    have := (Nat.div_add_mod d mod.days).symm; rw [Nat.mul_comm] at this; exact this
  let i := seek mod r (mod.bins - 1)
  have hs : mod.start i ≤ r ∧ r < mod.start (i + 1) := seek_spec mod h0 hcyc hbins r hr
  have hi : i < mod.bins := by
    by_cases hge : mod.bins ≤ i
    · have := start_mono mod h0 hcyc hbins hmono mod.bins i hge; omega
    · omega
  change mod.start (q * mod.bins + i) ≤ d ∧ d < mod.start (q * mod.bins + i + 1)
  constructor
  · rw [start_cycle mod hcyc q i]; omega
  · by_cases hi1 : i + 1 < mod.bins
    · rw [show q * mod.bins + i + 1 = q * mod.bins + (i + 1) by omega, start_cycle mod hcyc q (i + 1)]
      omega
    · have hi1eq : i + 1 = mod.bins := by omega
      rw [show q * mod.bins + i + 1 = 0 + (q + 1) * mod.bins by rw [Nat.succ_mul]; omega]
      rw [start_add_cycle mod hcyc (q + 1) 0, h0, Nat.succ_mul]
      rw [hi1eq, hstartbins] at hs; omega

theorem gen_predicateRange (mod : Model) (h0 : mod.start 0 = 0) (hcyc : cycleShift mod)
    (hbins : 0 < mod.bins) (hmono : ∀ i, i < mod.bins → mod.start i < mod.start (i + 1)) :
    predicateRange mod := by
  intro d i
  have hs := gen_locate mod h0 hcyc hbins hmono d
  have hmon := start_mono mod h0 hcyc hbins hmono
  constructor
  · intro h; subst h; exact hs
  · intro hdi
    by_cases heq : fast mod d = i
    · exact heq
    · rcases Nat.lt_or_gt_of_ne heq with hlt | hgt
      · have := hmon (fast mod d + 1) i (by omega); omega
      · have := hmon (i + 1) (fast mod d) (by omega); omega

theorem gen_predecessor (mod : Model) (h0 : mod.start 0 = 0) (hcyc : cycleShift mod)
    (hbins : 0 < mod.bins) (hmono : ∀ i, i < mod.bins → mod.start i < mod.start (i + 1)) :
    predecessor mod := by
  intro i
  have hstrict := start_strict_mono mod h0 hcyc hbins hmono i
  exact (gen_predicateRange mod h0 hcyc hbins hmono (mod.start (i + 1) - 1) i).mpr (by omega)

theorem gen_cyclePopulation (mod : Model) (h0 : mod.start 0 = 0) (hcyc : cycleShift mod)
    (hbins : 0 < mod.bins) (hmono : ∀ i, i < mod.bins → mod.start i < mod.start (i + 1)) :
    cyclePopulation mod := by
  intro i n
  have hmon := start_mono mod h0 hcyc hbins hmono
  induction n with
  | zero => simp
  | succ n ih =>
      rw [List.range_succ, List.map_append, List.sum_append]
      simp only [List.map_singleton, List.sum_singleton]
      rw [ih]
      dsimp [span]
      have h1 := hmon i (i + n) (by omega)
      have h2 := hmon (i + n) (i + n + 1) (by omega)
      rw [show i + (n + 1) = i + n + 1 by omega]; omega

private theorem fast_mono (mod : Model) (h0 : mod.start 0 = 0) (hcyc : cycleShift mod)
    (hbins : 0 < mod.bins) (hmono : ∀ i, i < mod.bins → mod.start i < mod.start (i + 1))
    {d e : Nat} (hde : d ≤ e) : fast mod d ≤ fast mod e := by
  have hmon := start_mono mod h0 hcyc hbins hmono
  have hs1 := gen_locate mod h0 hcyc hbins hmono d
  have hs2 := gen_locate mod h0 hcyc hbins hmono e
  by_cases hgt : fast mod e < fast mod d
  · have := hmon (fast mod e + 1) (fast mod d) (by omega); omega
  · omega

private theorem fast_step (mod : Model) (h0 : mod.start 0 = 0) (hcyc : cycleShift mod)
    (hbins : 0 < mod.bins) (hmono : ∀ i, i < mod.bins → mod.start i < mod.start (i + 1))
    (d : Nat) : fast mod (d + 1) ≤ fast mod d + 1 := by
  have hmon := start_mono mod h0 hcyc hbins hmono
  have hs1 := gen_locate mod h0 hcyc hbins hmono d
  have hs2 := gen_locate mod h0 hcyc hbins hmono (d + 1)
  by_cases hgt : fast mod d + 2 ≤ fast mod (d + 1)
  · have h1 := hmon (fast mod d + 2) (fast mod (d + 1)) hgt
    have h2 := start_strict_mono mod h0 hcyc hbins hmono (fast mod d + 1)
    rw [show fast mod d + 1 + 1 = fast mod d + 2 by omega] at h2
    omega
  · omega

theorem gen_coverBlocks (mod : Model) (h0 : mod.start 0 = 0) (hcyc : cycleShift mod)
    (hbins : 0 < mod.bins) (hmono : ∀ i, i < mod.bins → mod.start i < mod.start (i + 1)) :
    coverBlocks mod := by
  have hfwd : ∀ (lo t i : Nat), fast mod lo ≤ i ∧ i ≤ fast mod (lo + t) →
      ∃ d, lo ≤ d ∧ d < lo + t + 1 ∧ fast mod d = i := by
    intro lo t
    induction t with
    | zero =>
        intro i h; simp only [Nat.add_zero] at h
        exact ⟨lo, by omega, by omega, by omega⟩
    | succ t ih =>
        intro i h
        by_cases hle : i ≤ fast mod (lo + t)
        · rcases ih i ⟨h.1, hle⟩ with ⟨d, hdlo, hdhi, hfd⟩
          exact ⟨d, hdlo, by omega, hfd⟩
        · have hs := fast_step mod h0 hcyc hbins hmono (lo + t)
          have h2 : i ≤ fast mod (lo + t + 1) := by
            simpa [Nat.add_assoc] using h.2
          exact ⟨lo + t + 1, by omega, by omega, by omega⟩
  intro lo hi i hlohi
  constructor
  · intro hb
    have hhi : hi = lo + (hi - 1 - lo) + 1 := by omega
    rw [hhi]
    exact hfwd lo (hi - 1 - lo) i (by rw [show lo + (hi - 1 - lo) = hi - 1 by omega]; exact hb)
  · rintro ⟨d, hdlo, hdhi, rfl⟩
    exact ⟨fast_mono mod h0 hcyc hbins hmono hdlo,
      fast_mono mod h0 hcyc hbins hmono (by omega : d ≤ hi - 1)⟩

/-! ## Concrete Gregorian models: `Month`, `Quarter`, `CivilYear` -/

namespace Month

/-- Gregorian calendar months (4800 months per 400-year cycle of 146097 days). -/
def model : Model := ⟨monthStart, 4800, 146097⟩

theorem h0 : model.start 0 = 0 := monthStart_zero
theorem hbins : 0 < model.bins := by decide
theorem hcyc : cycleShift model := fun i => monthStart_add_4800 i
theorem hmono : ∀ i, i < model.bins → model.start i < model.start (i + 1) :=
  fun i _ => monthStart_succ i

theorem locate_sound : locate model := gen_locate model h0 hcyc hbins hmono
theorem predicateRange_sound : predicateRange model := gen_predicateRange model h0 hcyc hbins hmono
theorem predecessor_sound : predecessor model := gen_predecessor model h0 hcyc hbins hmono
theorem cyclePopulation_sound : cyclePopulation model := gen_cyclePopulation model h0 hcyc hbins hmono
theorem coverBlocks_sound : coverBlocks model := gen_coverBlocks model h0 hcyc hbins hmono

end Month

namespace Quarter

/-- Gregorian calendar quarters starting in January (1600 quarters per 400-year cycle). -/
def model : Model := ⟨fun i => monthStart (3 * i), 1600, 146097⟩

theorem h0 : model.start 0 = 0 := monthStart_zero
theorem hbins : 0 < model.bins := by decide
theorem hcyc : cycleShift model := fun i => by
  change monthStart (3 * (i + 1600)) = monthStart (3 * i) + 146097
  rw [show 3 * (i + 1600) = 3 * i + 4800 by omega]
  exact monthStart_add_4800 (3 * i)
theorem hmono : ∀ i, i < model.bins → model.start i < model.start (i + 1) :=
  fun i _ => monthStart_strict (3 * i) (3 * (i + 1)) (by omega)

theorem locate_sound : locate model := gen_locate model h0 hcyc hbins hmono
theorem predicateRange_sound : predicateRange model := gen_predicateRange model h0 hcyc hbins hmono
theorem predecessor_sound : predecessor model := gen_predecessor model h0 hcyc hbins hmono
theorem cyclePopulation_sound : cyclePopulation model := gen_cyclePopulation model h0 hcyc hbins hmono
theorem coverBlocks_sound : coverBlocks model := gen_coverBlocks model h0 hcyc hbins hmono

end Quarter

namespace CivilYear

/-- Gregorian civil years with century exceptions (400 years per 146097-day cycle). -/
def model : Model := ⟨years, 400, 146097⟩

theorem h0 : model.start 0 = 0 := by unfold model years; simp
theorem hbins : 0 < model.bins := by decide
theorem hcyc : cycleShift model := fun i => by
  change years (i + 400) = years i + 146097
  simpa using years400 i 1
theorem hmono : ∀ i, i < model.bins → model.start i < model.start (i + 1) :=
  fun i _ => years_strict i (i + 1) (by omega)

theorem locate_sound : locate model := gen_locate model h0 hcyc hbins hmono
theorem predicateRange_sound : predicateRange model := gen_predicateRange model h0 hcyc hbins hmono
theorem predecessor_sound : predecessor model := gen_predecessor model h0 hcyc hbins hmono
theorem cyclePopulation_sound : cyclePopulation model := gen_cyclePopulation model h0 hcyc hbins hmono
theorem coverBlocks_sound : coverBlocks model := gen_coverBlocks model h0 hcyc hbins hmono

end CivilYear

#guard fast Month.model 31 == 1
#guard fast Quarter.model 90 == 1
#guard fast CivilYear.model 365 == 1

end TinylambOpt.Storage.GregorianCalendarRanges
