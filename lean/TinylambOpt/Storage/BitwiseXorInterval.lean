import Std

/-!
# Bitwise XOR derived zone-map interval pruning

Proves that given independent per-column min/max bounds `a = [a.lo, a.hi]` and
`b = [b.lo, b.hi]` on non-negative integer columns, the high common prefix of
`a` and `b` yields a conservative interval `[base, base + 2^w - 1]` covering
`x ^^^ y` for every row `(x, y)` in the block, where
`w = max (width (a.lo ^^^ a.hi)) (width (b.lo ^^^ b.hi))` and
`base = ((a.lo ^^^ b.lo) / 2^w) * 2^w`.

From `soundInterval_xor`, generic block-pruning theorems `skipRange_xor` (whole
block skipped when the derived interval does not intersect `[lo, hi)`) and
`takeAll_xor` (per-row predicate eliminated when the derived interval lies
entirely inside `[lo, hi)`) follow constructively.

Backs `executor/detail/columnar_tlcs_predicates.cpp:412-427`.
-/

namespace TinylambOpt.Storage.BitwiseXorInterval

/-- Bit-width of a natural number (`width 0 = 0`, `width n = log2 n + 1`). -/
def width (n : Nat) : Nat :=
  if n == 0 then 0 else n.log2 + 1

/-- Inclusive min/max column bounds. -/
structure Bounds where
  lo : Nat
  hi : Nat
  deriving DecidableEq, Repr

def inside (r : Bounds) (x : Nat) : Prop :=
  r.lo ≤ x ∧ x ≤ r.hi

abbrev Row := Nat × Nat

structure Kernel where
  score : Nat → Row → Nat
  bounds : Nat → Bounds → Bounds → Bounds

def covers (p : List (Option Row)) (a b : Bounds) : Prop :=
  ∀ r ∈ p, ∀ x y, r = some (x, y) → inside a x ∧ inside b y

def scores (f : Kernel) (t : Nat) (p : List (Option Row)) : List Nat :=
  p.filterMap (fun r => r.map (f.score t))

def selected (f : Kernel) (t : Nat) (p : List (Option Row)) (lo hi : Nat) : List Nat :=
  (scores f t p).filter (fun v => lo ≤ v && v < hi)

def allows (r : Bounds) (lo hi : Nat) : Bool :=
  lo ≤ r.hi && r.lo < hi && lo < hi

/-- Conservative score interval from independent column min/max bounds. -/
def soundInterval (f : Kernel) : Prop :=
  ∀ t a b x y, inside a x → inside b y → inside (f.bounds t a b) (f.score t (x, y))

/-- Drop a whole block for a range test, preserving empty and NULL blocks. -/
def skipRange (f : Kernel) : Prop :=
  ∀ t p a b lo hi, covers p a b → allows (f.bounds t a b) lo hi = false →
    selected f t p lo hi = []

/-- Eliminate the per-row predicate once the entire derived interval fits. -/
def takeAll (f : Kernel) : Prop :=
  ∀ t p a b lo hi, covers p a b → lo ≤ (f.bounds t a b).lo →
    (f.bounds t a b).hi < hi → selected f t p lo hi = scores f t p

/-- Bitwise XOR kernel: high common prefixes bound `x ^^^ y`. -/
def xorKernel : Kernel :=
  ⟨fun _ (x, y) => x ^^^ y,
   fun _ a b =>
     let w := max (width (a.lo ^^^ a.hi)) (width (b.lo ^^^ b.hi))
     let base := ((a.lo ^^^ b.lo) / 2 ^ w) * 2 ^ w
     ⟨base, base + 2 ^ w - 1⟩⟩

private theorem xor_eq_zero {a b : Nat} (h : a ^^^ b = 0) : a = b := by
  have hh := congrArg (fun x => x ^^^ b) h
  simpa [Nat.xor_assoc] using hh

private theorem width_lt_pow (n : Nat) : n < 2 ^ width n := by
  by_cases hn : n = 0
  · subst n
    simp [width]
  · simp [width, hn]
    exact (Nat.log2_eq_iff hn).mp rfl |>.2

private theorem div_eq_of_interval (lo hi x w : Nat) (hlo : lo ≤ x) (hhi : x ≤ hi)
    (hw : width (lo ^^^ hi) ≤ w) : x / 2 ^ w = lo / 2 ^ w := by
  have hlt : lo ^^^ hi < 2 ^ w := by
    calc
      lo ^^^ hi < 2 ^ width (lo ^^^ hi) := width_lt_pow _
      _ ≤ 2 ^ w := Nat.pow_le_pow_right (by decide) hw
  have hdiv : (lo ^^^ hi) / 2 ^ w = 0 := Nat.div_eq_of_lt hlt
  have hq : lo / 2 ^ w = hi / 2 ^ w := by
    apply xor_eq_zero
    rw [← Nat.xor_div_two_pow]
    exact hdiv
  apply Nat.le_antisymm
  · rw [hq]
    exact Nat.div_le_div_right hhi
  · exact Nat.div_le_div_right hlo

private theorem score_mem {f : Kernel} {t : Nat} {p : List (Option Row)} {v : Nat}
    (hv : v ∈ scores f t p) :
    ∃ r ∈ p, ∃ x y, r = some (x, y) ∧ v = f.score t (x, y) := by
  rcases List.mem_filterMap.mp hv with ⟨r, hr, hmap⟩
  rcases Option.map_eq_some_iff.mp hmap with ⟨xy, hrxy, hscore⟩
  rcases xy with ⟨x, y⟩
  exact ⟨r, hr, x, y, hrxy, hscore.symm⟩

private theorem score_bounds {f : Kernel} {t : Nat} {p : List (Option Row)} {a b : Bounds}
    (hs : soundInterval f) (hc : covers p a b) {v : Nat} (hv : v ∈ scores f t p) :
    inside (f.bounds t a b) v := by
  rcases score_mem hv with ⟨r, hr, x, y, hrxy, rfl⟩
  exact hs t a b x y (hc r hr x y hrxy).1 (hc r hr x y hrxy).2

theorem skipRange_of_sound {f : Kernel} (hs : soundInterval f) : skipRange f := by
  intro t p a b lo hi hc hn
  apply List.filter_eq_nil_iff.mpr
  intro v hv hpass
  have hpred : (lo ≤ v && v < hi) = true := hpass
  simp only [Bool.and_eq_true, decide_eq_true_eq] at hpred
  have hb := score_bounds hs hc hv
  simp only [inside] at hb
  simp [allows] at hn
  omega

theorem takeAll_of_sound {f : Kernel} (hs : soundInterval f) : takeAll f := by
  intro t p a b lo hi hc hlo hhi
  change (scores f t p).filter (fun v => lo ≤ v && v < hi) = scores f t p
  rw [List.filter_eq_self.mpr]
  intro v hv
  have hb := score_bounds hs hc hv
  simp only [Bool.and_eq_true, decide_eq_true_eq]
  exact ⟨Nat.le_trans hlo hb.1, Nat.lt_of_le_of_lt hb.2 hhi⟩

theorem soundInterval_xor : soundInterval xorKernel := by
  intro t a b x y hx hy
  obtain ⟨ha1, ha2⟩ := hx
  obtain ⟨hb1, hb2⟩ := hy
  let w := max (width (a.lo ^^^ a.hi)) (width (b.lo ^^^ b.hi))
  let base := ((a.lo ^^^ b.lo) / 2 ^ w) * 2 ^ w
  change base ≤ x ^^^ y ∧ x ^^^ y ≤ base + 2 ^ w - 1
  have hqa : x / 2 ^ w = a.lo / 2 ^ w :=
    div_eq_of_interval a.lo a.hi x w ha1 ha2 (Nat.le_max_left _ _)
  have hqb : y / 2 ^ w = b.lo / 2 ^ w :=
    div_eq_of_interval b.lo b.hi y w hb1 hb2 (Nat.le_max_right _ _)
  have hq : (x ^^^ y) / 2 ^ w = (a.lo ^^^ b.lo) / 2 ^ w := by
    rw [Nat.xor_div_two_pow, hqa, hqb, ← Nat.xor_div_two_pow]
  have hp : 0 < 2 ^ w := Nat.two_pow_pos w
  constructor
  · dsimp [base]
    rw [← hq]
    exact Nat.div_mul_le_self (x ^^^ y) (2 ^ w)
  · dsimp [base]
    rw [← hq]
    have hlt' : x ^^^ y < 2 ^ w * ((x ^^^ y) / 2 ^ w + 1) :=
      Nat.lt_mul_div_succ (x ^^^ y) hp
    have hlt'' : x ^^^ y < ((x ^^^ y) / 2 ^ w) * 2 ^ w + 2 ^ w := by
      calc
        x ^^^ y < 2 ^ w * ((x ^^^ y) / 2 ^ w + 1) := hlt'
        _ = ((x ^^^ y) / 2 ^ w) * 2 ^ w + 2 ^ w := by
          rw [Nat.mul_add, Nat.mul_one, Nat.mul_comm (2 ^ w)]
    omega

theorem skipRange_xor : skipRange xorKernel :=
  skipRange_of_sound soundInterval_xor

theorem takeAll_xor : takeAll xorKernel :=
  takeAll_of_sound soundInterval_xor

end TinylambOpt.Storage.BitwiseXorInterval
