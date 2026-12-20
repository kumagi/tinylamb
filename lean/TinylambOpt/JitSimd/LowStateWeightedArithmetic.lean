import TinylambOpt.JitSimd.BranchlessJitCodegen

/-!
WidenGoal covers a signed 64-bit initial state and an unsigned 32-bit
weight. PrefixGoal and CheckedRunGoal describe the legacy per-run INT64
check. Current SUM retains i128 across runs and checks only at finalization.
-/

namespace TinylambOpt.JitSimd.LowStateWeightedArithmetic

/-- Every intermediate sum lies between the endpoints of a constant run. -/
def PrefixGoal : Prop :=
  ∀ (s x : Int) (n : Nat), InI64 s → InI64 x →
    (InI64 (s + x * n) ↔ ∀ k : Nat, k ≤ n → InI64 (s + x * k))

/-- Signed input and zero-extended weight fit the emitted i128 multiply and add. -/
def WidenGoal : Prop :=
  ∀ (s x : BitVec 64) (w : BitVec 32),
    let product := x.signExtend 128 * w.zeroExtend 128
    product.toInt = x.toInt * w.toNat ∧
    (s.signExtend 128 + product).toInt = s.toInt + x.toInt * w.toNat

/-- The truncation guard returns exactly the checked sequential SUM, ignoring NULL payloads.
The caller supplies zero for an empty slot. -/
def CheckedRunGoal : Prop :=
  ∀ (s x : BitVec 64) (w : BitVec 32) (valid : Bool),
    let wide := s.signExtend 128 + x.signExtend 128 * w.zeroExtend 128
    let low := wide.truncate 64
    foldCheckedSum s.toInt (List.replicate w.toNat (if valid then some x.toInt else none)) =
      if !valid then some s.toInt else
      if low.signExtend 128 = wide then some low.toInt else none

/-- COUNT rejects exactly when a prefix of the valid increments would overflow. -/
def CountGuardGoal : Prop :=
  ∀ (c : Int) (w : BitVec 32), 0 ≤ c → InI64 c →
    (c > i64MaxInt - w.toNat ↔ ∃ i : Nat, i ≤ w.toNat ∧ ¬ InI64 (c + i))

/-- Monotonicity in either direction bounds every prefix by the endpoints. -/
theorem prefixBound : PrefixGoal := by
  intro s x n hs _
  constructor
  · intro hn k hk
    unfold InI64 at *
    have h : (k : Int) ≤ n := by omega
    by_cases pos : 0 ≤ x
    · have := Int.mul_le_mul_of_nonneg_left h pos
      have := Int.mul_nonneg pos (Int.natCast_nonneg k)
      omega
    · have := Int.mul_le_mul_of_nonpos_left (show x ≤ 0 by omega) h
      have := Int.mul_nonpos_of_nonpos_of_nonneg (show x ≤ 0 by omega) (Int.natCast_nonneg k)
      omega
  · exact fun h => h n (Nat.le_refl _)

/-- The signed interpretation of any i64 lane fits the SQL range. -/
private theorem fits (x : BitVec 64) : InI64 x.toInt := by
  have := BitVec.le_toInt x
  have := BitVec.toInt_lt (x := x)
  unfold InI64 i64MinInt i64MaxInt
  omega

/-- Even the largest possible product and initial state fit i128. -/
theorem widen : WidenGoal := by
  intro s x w
  have hs := fits s
  have hx := fits x
  unfold InI64 i64MinInt i64MaxInt at hs hx
  have hw := w.isLt
  have := Int.mul_le_mul_of_nonneg_right hx.2 (Int.natCast_nonneg w.toNat)
  have := Int.mul_le_mul_of_nonneg_right hx.1 (Int.natCast_nonneg w.toNat)
  have weight : (w.zeroExtend 128).toInt = w.toNat := by
    rw [BitVec.zeroExtend, BitVec.toInt_setWidth, Int.bmod_eq_of_le] <;> omega
  have prod : (x.signExtend 128 * w.zeroExtend 128).toInt = x.toInt * w.toNat := by
    rw [BitVec.toInt_mul, weight, BitVec.toInt_signExtend_of_le (by decide)]
    apply Int.bmod_eq_of_le <;> omega
  refine ⟨prod, ?_⟩
  rw [BitVec.toInt_add, prod, BitVec.toInt_signExtend_of_le (by decide)]
  apply Int.bmod_eq_of_le <;> omega

/-- A repeated checked addition succeeds exactly at representable endpoints. -/
private theorem repeated (s x : Int) (n : Nat) (hs : InI64 s) (hx : InI64 x) :
    foldCheckedSum s (List.replicate n (some x)) =
      if i64MinInt ≤ s + x * n ∧ s + x * n ≤ i64MaxInt then some (s+x*n) else none := by
  induction n generalizing s with
  | zero => simp [foldCheckedSum, hs.1, hs.2]
  | succ n ih =>
    rw [List.replicate_succ, foldCheckedSum]
    split
    · rename_i h
      rw [ih _ h, Int.natCast_succ, Int.mul_add, Int.mul_one,
        show s + (x * n + x) = s + x + x * n by omega]
    · rename_i h
      symm
      apply ite_eq_right
      intro ht
      have := (prefixBound s x (n+1) hs hx).mp ht 1 (by omega)
      simp [InI64,h] at this

/-- A successful sign-extension round trip recovers the mathematical total. -/
private theorem narrow (v : BitVec 128) :
    (if (v.truncate 64).signExtend 128 = v then some (v.truncate 64).toInt else none) =
    (if i64MinInt ≤ v.toInt ∧ v.toInt ≤ i64MaxInt then some v.toInt else none) := by
  by_cases h : InI64 v.toInt
  · have eq : (v.truncate 64).toInt = v.toInt := by
      unfold InI64 i64MinInt i64MaxInt at h
      rw [BitVec.truncate, ← BitVec.signExtend_eq_setWidth_of_le _ (by decide),
        BitVec.toInt_signExtend_eq_toInt_bmod_of_le _ (by decide)]
      apply Int.bmod_eq_of_le <;> omega
    have ext := BitVec.eq_of_toInt_eq
      ((BitVec.toInt_signExtend_of_le (v := 128) (by decide : 64 ≤ 128)).trans eq)
    rw [ite_eq_left ext, ite_eq_left h, eq]
  · rw [ite_eq_right h, ite_eq_right]
    intro he
    apply h
    rw [← he, BitVec.toInt_signExtend_of_le (by decide)]
    exact fits _

/-- NULL skips arithmetic. Non-NULL runs use the full i128 total. -/
theorem checkedRun : CheckedRunGoal := by
  intro s x w valid
  cases valid with
  | false =>
    suffices ∀ n, foldCheckedSum s.toInt (List.replicate n none) = some s.toInt from this _
    intro n
    induction n <;> simp_all [List.replicate_succ, foldCheckedSum]
  | true =>
    simp only [Bool.not_true, Bool.false_eq_true, ↓reduceIte]
    rw [narrow, (widen s x w).2, repeated _ _ _ (fits s) (fits x)]

/-- Counts only increase, so the last increment suffices. -/
theorem countGuard : CountGuardGoal := by
  intro c w _ h
  unfold InI64 at *
  constructor
  · intro bad; exact ⟨w.toNat, Nat.le_refl _, by omega⟩
  · rintro ⟨i,hi,ho⟩; omega

end TinylambOpt.JitSimd.LowStateWeightedArithmetic
