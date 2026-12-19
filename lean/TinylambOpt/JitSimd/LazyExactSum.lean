import TinylambOpt.Algebra.FloatIdentities

/-!
kTwoSumF64 operates after input conversion. Finite binary64 numbers are
integers in units of the least positive subnormal. Both zeros denote zero here.
Each operation rounds separately, without contraction or reassociation.
-/

namespace TinylambOpt.JitSimd.LazyExactSum

open FloatIdentities

/-- Normal and subnormal significands, including zero. -/
def finite64 (x : Int) : Prop :=
  ∃ (m : Int) (e : Nat), m.natAbs < 2^53 ∧ e ≤ 2045 ∧ x = m * 2^e

/-- Least significant bit of the normalized significand is zero. -/
def even64 (x : Int) : Prop :=
  ∃ (m : Int) (e : Nat), m.natAbs < 2^53 ∧ (e = 0 ∨ 2^52 ≤ m.natAbs) ∧
    e ≤ 2045 ∧ m % 2 = 0 ∧ x = m * 2^e

/-- Round to nearest with ties to even. Overflow returns no finite value. -/
def Nearest (round : Int → Option Int) : Prop :=
  ∀ x y, round x = some y ↔
    x.natAbs < (2^54 - 1) * 2^2044 ∧ finite64 y ∧
    ∀ z, finite64 z → z ≠ y →
      (x-y).natAbs < (x-z).natAbs ∨ ((x-y).natAbs = (x-z).natAbs ∧ even64 y)

/-- Knuth's residual in LLVM instruction order. -/
def twoSum (round : Int → Option Int) (a b : Int) : Option (Int × Int) := do
  let s ← round (a+b)
  let t ← round (s-a)
  let u ← round (s-t)
  let v ← round (a-u)
  let w ← round (b-t)
  let err ← round (v+w)
  return (s, err)

/-- A finite candidate with zero residual can stay inline without loss. -/
def InlineGoal : Prop :=
  ∀ round, Nearest round → ∀ a b s, finite64 a → finite64 b →
    twoSum round a b = some (s, 0) → s = a + b

/-- On rejection the exact accumulator starts from the old inline value
and consumes the rejected input once. The result is independent of promotion time. -/
def PromotionGoal : Prop :=
  ∀ round, Nearest round → ∀ (xs ys : List Int) (s : Int),
    (∀ x ∈ xs, finite64 x) →
    xs.foldlM (fun a b => do
      let (c,e) ← twoSum round a b
      if e = 0 then some c else none) 0 = some s →
    ys.foldl (· + ·) s = (xs ++ ys).sum

/-- Nonfinite inputs must leave the inline representation before arithmetic commits. -/
def ExceptionalGoal (accept : FpValue → FpValue → Bool) : Prop :=
  ∀ old, accept old .nan = false ∧ ∀ sign, accept old (.infinity sign) = false

/-! Grid lemmas use integer units throughout. The proofs only need nearest
rounding, so the tie rule never has to be inferred from a rounded result. -/

/-- Negation changes only the sign of a finite significand. -/
private theorem negFinite {x : Int} (h : finite64 x) : finite64 (-x) := by
  obtain ⟨m,e,hm,he,rfl⟩ := h
  exact ⟨-m,e,by simpa,he,by rw [Int.neg_mul]⟩

/-- All integers below the significand limit fit at exponent zero. -/
private theorem tiny (x : Int) (h : x.natAbs < 2^53) : finite64 x :=
  ⟨x,0,h,by decide,by simp⟩

/-- A value on the grid fits if its magnitude fits the significand. -/
private theorem onGrid {e : Nat} {x : Int} (he : e ≤ 2045)
    (div : (2:Int)^e ∣ x) (small : x.natAbs < 2^53 * 2^e) : finite64 x := by
  obtain ⟨m,rfl⟩ := div
  refine ⟨m,e,?_,he,Int.mul_comm _ _⟩
  rw [Int.natAbs_mul,Int.natAbs_pow,Nat.mul_comm] at small
  exact Nat.lt_of_mul_lt_mul_right small

/-- A coarser grid is contained in every finer grid. -/
private theorem divides {e f : Nat} (h : e ≤ f) (m : Int) :
    (2:Int)^e ∣ m * 2^f := by
  have d : (2:Int)^e ∣ (2:Int)^f := by
    exact_mod_cast Nat.pow_dvd_pow 2 h
  exact Int.dvd_mul_of_dvd_right d

/-- Bound a finite number by the first magnitude outside its significand range. -/
private theorem magnitude (m : Int) (e : Nat) (hm : m.natAbs < 2^53) :
    (m * 2^e).natAbs < 2^53 * 2^e := by
  rw [Int.natAbs_mul,Int.natAbs_pow]
  exact Nat.mul_lt_mul_of_pos_right hm (Nat.pow_pos (by decide))

/-- Both operands are multiples of the finer grid, with at least one fitting it. -/
private theorem commonGrid {x y : Int} (hx : finite64 x) (hy : finite64 y) :
    ∃ e : Nat, e ≤ 2045 ∧ (2:Int)^e ∣ x ∧ (2:Int)^e ∣ y ∧
      (x.natAbs < 2^53 * 2^e ∨ y.natAbs < 2^53 * 2^e) := by
  obtain ⟨m,e,hm,he,rfl⟩ := hx
  obtain ⟨n,f,hn,hf,rfl⟩ := hy
  by_cases h : e ≤ f
  · exact ⟨e,he,divides (Nat.le_refl _) _,divides h _,.inl (magnitude _ _ hm)⟩
  · exact ⟨f,hf,divides (by omega) _,divides (Nat.le_refl _) _,.inr (magnitude _ _ hn)⟩

/-- Sterbenz cancellation, expressed without division. -/
private theorem cancellation {x y : Int} (hx : finite64 x) (hy : finite64 y)
    (a : (x-y).natAbs ≤ x.natAbs) (b : (x-y).natAbs ≤ y.natAbs) : finite64 (x-y) := by
  obtain ⟨e,he,dx,dy,small⟩ := commonGrid hx hy
  exact onGrid he (Int.dvd_sub dx dy) (by omega)

variable {round : Int → Option Int} {x y z : Int}

/-- A nearest result is at least as close as any other finite candidate. -/
private theorem closer (hn : Nearest round) (hr : round x = some y) (hz : finite64 z) :
    (x-y).natAbs ≤ (x-z).natAbs := by
  by_cases h : z = y
  · subst z; exact Nat.le_refl _
  · have := ((hn x y).mp hr).2.2 z hz h
    omega

/-- A representable mathematical result needs no rounding. -/
private theorem exactRound (hn : Nearest round) (hr : round x = some y)
    (hx : finite64 x) : y = x := by
  have := closer hn hr hx
  omega

/-- Rounding cannot cross a representable magnitude in either direction. -/
private theorem bracket (hn : Nearest round) (hr : round x = some y) (hz : finite64 z) :
    (x.natAbs ≤ z.natAbs → y.natAbs ≤ z.natAbs) ∧
    (z.natAbs ≤ x.natAbs → z.natAbs ≤ y.natAbs) := by
  have := closer hn hr hz
  have := closer hn hr (negFinite hz)
  have := closer hn hr (tiny 0 (by decide))
  constructor <;> intro h <;> omega

/-- No nonzero multiple of the least subnormal can round to zero. -/
private theorem zeroRound (hn : Nearest round) (hr : round x = some 0) : x = 0 := by
  have := bracket hn hr (tiny 1 (by decide))
  omega

/-- Rounding a sum cannot introduce bits below the finest input grid. -/
private theorem roundedGrid (hn : Nearest round) (hr : round x = some y)
    {e : Nat} (he : e ≤ 2045) (dx : (2:Int)^e ∣ x) : (2:Int)^e ∣ y := by
  by_cases small : x.natAbs < 2^53 * 2^e
  · rw [exactRound hn hr (onGrid he dx small)]
    exact dx
  have boundary : finite64 ((2:Int)^52 * 2^e) := ⟨_,e,by decide,he,rfl⟩
  have hb := (bracket hn hr boundary).2
  rw [Int.natAbs_mul, Int.natAbs_pow, Int.natAbs_pow] at hb
  change 2^52 * 2^e ≤ x.natAbs → 2^52 * 2^e ≤ y.natAbs at hb
  obtain ⟨m,f,hm,hf,rfl⟩ := ((hn x y).mp hr).2.1
  apply divides
  apply Classical.byContradiction; intro h
  have p := Nat.pow_le_pow_right (by decide : 0 < 2) (show f+1 ≤ e by omega)
  rw [Nat.pow_succ] at p
  have := magnitude m f hm
  omega

/-- The residual of one rounded subtraction fits the common input grid. -/
private theorem residual (hn : Nearest round) (hx : finite64 x) (hy : finite64 y)
    (hr : round (x-y) = some z) : finite64 (x-y-z) := by
  obtain ⟨e,he,dx,dy,small⟩ := commonGrid hx hy
  have d := Int.dvd_sub dx dy
  have := closer hn hr hx
  have := closer hn hr (negFinite hy)
  exact onGrid he (Int.dvd_sub d (roundedGrid hn hr he d)) (by omega)

/-- Doubling shifts the exponent unless the result reaches the overflow binade. -/
private theorem twice (hx : finite64 x) :
    finite64 (2*x) ∨ 2^53 * 2^2045 ≤ (2*x).natAbs := by
  obtain ⟨m,e,hm,he,rfl⟩ := hx
  rw [← Int.mul_assoc]
  by_cases h : e < 2045
  · left
    refine ⟨m,e+1,hm,by omega,?_⟩
    rw [Int.pow_succ]; ac_rfl
  · have eq : e = 2045 := by omega
    subst e
    by_cases fits : (2*m).natAbs < 2^53
    · exact .inl ⟨_,_,fits,by decide,rfl⟩
    · right
      rw [Int.natAbs_mul,Int.natAbs_pow]
      rw [show (2:Int).natAbs = 2 from rfl]
      generalize (2:Nat)^2045 = scale
      exact Nat.mul_le_mul_right scale (Nat.le_of_not_lt fits)

/-- Halving is exact except for an odd number of minimum subnormal units.
In that case choose the next integer magnitude up. -/
private theorem half (hx : finite64 x) :
    ∃ z, finite64 z ∧ x.natAbs ≤ 2*z.natAbs ∧ 2*z.natAbs ≤ x.natAbs+1 := by
  obtain ⟨m,e,hm,he,rfl⟩ := hx
  cases e with
  | zero =>
    simp only [Int.pow_zero,Int.mul_one]
    exact ⟨↑((m.natAbs+1)/2),tiny _ (by omega),by omega,by omega⟩
  | succ e =>
    refine ⟨m*2^e,⟨m,e,hm,by omega,rfl⟩,?_⟩
    simp only [Int.natAbs_mul,Int.natAbs_pow,Nat.pow_succ]
    rw [show (2:Int).natAbs = 2 from rfl, ← Nat.mul_assoc,Nat.mul_comm _ 2]
    exact ⟨Nat.le_refl _,Nat.le_succ _⟩

/-- All finite magnitudes lie strictly below the first overflowing binade. -/
private theorem belowLimit (hx : finite64 x) : x.natAbs < 2^53 * 2^2045 := by
  obtain ⟨m,e,hm,he,rfl⟩ := hx
  have bound := Nat.pow_le_pow_right (by decide : 0 < 2) he
  refine Nat.lt_of_lt_of_le (magnitude m e hm) ?_
  generalize (2:Nat)^2045 = scale at bound ⊢
  exact Nat.mul_le_mul_left _ bound

/-- A nonzero rounded value strictly exceeds its own absolute rounding error. -/
private theorem relative (hn : Nearest round) (hr : round x = some y)
    (h : y.natAbs ≤ (x-y).natAbs) : y = 0 := by
  obtain ⟨limit,hy,_⟩ := (hn _ _).mp hr
  have close := closer hn hr (tiny 0 (by decide))
  rcases twice hy with dbl|large
  · have := closer hn hr dbl
    omega
  · omega

/-- In a rounded sum with the larger operand first, subtracting it back
is exact. Cancellation is handled before applying the factor-of-two bound. -/
private theorem fast (hn : Nearest round) (hx : finite64 x) (hy : finite64 y)
    (hr : round (x+y) = some z) (ord : y.natAbs ≤ x.natAbs) : finite64 (z-x) := by
  by_cases fit : finite64 (x+y)
  · rw [exactRound hn hr fit, show x+y-x=y by omega]
    exact hy
  have big : y.natAbs < (x+y).natAbs := by
    apply Classical.byContradiction
    intro h
    apply fit
    rw [← Int.sub_neg x y]
    apply cancellation hx (negFinite hy) <;> omega
  have hz := ((hn _ _).mp hr).2.1
  have upper : z.natAbs ≤ 2*x.natAbs := by
    rcases twice hx with dbl|large
    · have := bracket hn hr dbl
      omega
    · have := belowLimit hz
      omega
  obtain ⟨c,hc,hlo,hhi⟩ := half hx
  have lower := (bracket hn hr hc).2 (by omega)
  have sign := closer hn hr (tiny 0 (by decide))
  apply cancellation hz hx <;> omega

/-- In an inexact sum, the rounded magnitude is at least that of the smaller
operand. A smaller exact magnitude would already fit by cancellation. -/
private theorem smaller (hn : Nearest round) (hx : finite64 x) (hy : finite64 y)
    (hr : round (x+y) = some z) (bad : z ≠ x+y) (ord : x.natAbs ≤ y.natAbs) :
    x.natAbs ≤ z.natAbs := by
  apply (bracket hn hr hx).2
  apply Classical.byContradiction
  intro h
  apply bad
  apply exactRound hn hr
  rw [← Int.sub_neg x y]
  apply cancellation hx (negFinite hy) <;> omega

/-- The recovery subtraction is exact in both operand orders. If the second
operand dominates, apply the ordered lemma to the next subtraction instead. -/
private theorem recover (hn : Nearest round) (hx : finite64 x) (hy : finite64 y)
    (hr : round (x+y) = some z) (bad : z ≠ x+y) {t : Int}
    (ht : round (z-x) = some t) : finite64 (z-t) := by
  by_cases ord : y.natAbs ≤ x.natAbs
  · rw [exactRound hn ht (fast hn hx hy hr ord), show z-(z-x)=x by omega]
    exact hx
  · have hz := ((hn _ _).mp hr).2.1
    have h := smaller hn hx hy hr bad (by omega)
    have ht' : round (z + -x) = some t := ht
    have back := fast hn hz (negFinite hx) ht' (by omega)
    rw [show z-t = -(t-z) by omega]
    exact negFinite back

/-- A zero final residual forces the rounding of b-t to be exact. Otherwise
its error would be at least its own magnitude, contradicting nearest rounding. -/
private theorem noLoss (hn : Nearest round) {a b s t u v w : Int}
    (ha : finite64 a) (hb : finite64 b) (hs : round (a+b) = some s)
    (ht : round (s-a) = some t) (hu : round (s-t) = some u)
    (hv : round (a-u) = some v) (hw : round (b-t) = some w)
    (herr : round (v+w) = some 0) : s = a+b := by
  apply Classical.byContradiction
  intro bad
  have hz := zeroRound hn herr
  have eu := exactRound hn hu (recover hn ha hb hs bad ht)
  have hres := residual hn ((hn _ _).mp hs).2.1 ha ht
  have ev := exactRound hn hv (show finite64 (a-u) by
    rw [show a-u = -(s-a-t) by omega]
    exact negFinite hres)
  have dist := closer hn ht hb
  have ew := relative hn hw (by omega)
  subst w
  have := zeroRound hn hw
  omega

/-- Extract the rounded sum and exactness certificate from one accepted update. -/
private theorem accepted (hn : Nearest round) (hx : finite64 x) (hy : finite64 y)
    (h : twoSum round x y = some (z,0)) : finite64 z ∧ z = x+y := by
  simp only [twoSum, Bind.bind, Option.bind_eq_some_iff, Option.pure_def, Option.some.injEq, Prod.mk.injEq] at h
  obtain ⟨s,hs,t,ht,u,hu,v,hv,w,hw,err,he,rfl,rfl⟩ := h
  exact ⟨((hn _ _).mp hs).2.1, noLoss hn hx hy hs ht hu hv hw he⟩

/-- Knuth's zero-residual guard certifies the exact integer sum. -/
theorem inlineExact : InlineGoal := by
  intro r hn a b s ha hb h
  exact (accepted hn ha hb h).2

/-- The speculative update returns no state when promotion is needed. -/
private def update (r : Int → Option Int) (a b : Int) : Option Int := do
  let (c,e) ← twoSum r a b
  if e = 0 then some c else none

/-- Each accepted prefix denotes the initial accumulator plus the exact input sum. -/
private theorem acceptedPrefix (hn : Nearest round) (xs : List Int)
    (hx : ∀ x ∈ xs, finite64 x) (a s : Int) (ha : finite64 a)
    (h : xs.foldlM (update round) a = some s) :
    s = a + xs.sum := by
  induction xs generalizing a with
  | nil => simpa [eq_comm] using h
  | cons x xs ih =>
    rw [List.foldlM_cons] at h
    cases he : twoSum round a x with
    | none => simp [update,he] at h
    | some p =>
      obtain ⟨b,e⟩ := p
      by_cases hz : e = 0
      · subst e
        obtain ⟨hb,eq⟩ := accepted hn ha (hx x (by simp)) he
        simp [update,he] at h
        have := ih (fun y hy => hx y (by simp [hy])) b hb h
        rw [List.sum_cons]
        omega
      · simp [update,he,hz] at h

/-- Replaying the rejected suffix in the exact accumulator preserves the total. -/
theorem promotion : PromotionGoal := by
  intro r hn xs ys s hx h
  have eq := acceptedPrefix hn xs hx 0 s (tiny 0 (by decide)) h
  rw [List.sum_append,eq,Int.zero_add]
  generalize xs.sum = a
  induction ys generalizing a with
  | nil => simp
  | cons y ys ih => rw [List.foldl_cons, ih, List.sum_cons,Int.add_assoc]

/-- A finite candidate and finite input are necessary for the inline update. -/
def acceptFinite (candidate input : FpValue) : Bool :=
  match candidate, input with
  | .finite _ _, .finite _ _ => true
  | _, _ => false

/-- NaN and either infinity always require the exact accumulator runtime. -/
theorem exceptional : ExceptionalGoal acceptFinite := by
  intro old
  cases old <;> exact ⟨rfl,fun _ => rfl⟩

end TinylambOpt.JitSimd.LazyExactSum
