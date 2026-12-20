import Std.Tactic

/-!
# LN-14. Signed aggregate state in AggregateAccumulator and the JIT

Non-NULL multiplicities must be checked against the signed count limit before
publishing a merge. All arithmetic below is mathematical, modeling a signed
widening before multiplication and an INT128 add before any INT64 conversion.
AVG exposes a rational to the final rounding routine. We verify the quotient
rounding step after normalization, not the platform ldexp implementation.
-/

namespace TinylambOpt.Execution.WideIntegerAggregate

/-- Unrounded numerator and number of non-NULL input rows. -/
structure State where
  total : Int
  count : Int
deriving DecidableEq

/-- Range envelope of a bag, including the empty or all-NULL bag. -/
def Valid (s : State) : Prop :=
  0 ≤ s.count ∧ s.count < 2^63 ∧
  -(2^63) * s.count ≤ s.total ∧ s.total ≤ (2^63 - 1) * s.count

/-- A weighted non-NULL run. NULL runs contribute the empty state. -/
def run (x n : Int) : State := ⟨x * n, n⟩

/-- Merge without applying either SQL finalizer. -/
def merge (a b : State) : State := ⟨a.total + b.total, a.count + b.count⟩

/-- Every weighted product is a valid partial state. -/
theorem run_valid (x n : Int) (hx : -(2^63) ≤ x ∧ x < 2^63)
    (hn : 0 ≤ n ∧ n < 2^63) : Valid (run x n) := by
  exact ⟨hn.1, hn.2, Int.mul_le_mul_of_nonneg_right hx.1 hn.1,
    Int.mul_le_mul_of_nonneg_right (by omega) hn.1⟩

/-- A checked count suffices for the next state, independent of partition order. -/
theorem merge_valid (a b : State) (ha : Valid a) (hb : Valid b)
    (hc : a.count + b.count < 2^63) : Valid (merge a b) := by
  simp only [Valid, merge] at *
  omega

/-- Applies to products and additions by run_valid and merge_valid. -/
theorem fits (s : State) (h : Valid s) :
    -(2^127) ≤ s.total ∧ s.total < 2^127 := by
  unfold Valid at h
  omega

/-- Actual i128 addition is exact even when neither partial fits INT64. -/
theorem merge_bits (x y : BitVec 128) (n m : Int)
    (hx : Valid ⟨x.toInt, n⟩) (hy : Valid ⟨y.toInt, m⟩) (hc : n + m < 2^63) :
    (x + y).toInt = x.toInt + y.toInt := by
  have hr := fits _ (merge_valid _ _ hx hy hc)
  simp only [merge] at hr
  rw [BitVec.toInt_add]
  apply Int.bmod_eq_of_le <;> omega

/-- Grouping into partial aggregates preserves the complete state. -/
theorem merge_assoc (a b c : State) :
    merge (merge a b) c = merge a (merge b c) := by
  simp [merge, Int.add_assoc]

/-- Work-stealing and spill replay may reorder these partials. -/
theorem merge_comm (a b : State) : merge a b = merge b a := by
  simp [merge, Int.add_comm]

/-- SQL NULL and overflow must be distinguishable. -/
inductive SumResult where
  | null
  | overflow
  | value (x : Int)
deriving DecidableEq

/-- Only SUM converts the final total to INT64. -/
def finishSum (s : State) : SumResult :=
  if s.count = 0 then .null
  else if -(2^63) ≤ s.total ∧ s.total < 2^63 then .value s.total
  else .overflow

/-- Empty frames return NULL. Nonempty frames retain the exact numerator. -/
def avgRatio (s : State) : Option (Int × Int) :=
  if s.count = 0 then none else some (s.total, s.count)

/-- A nonempty average has a positive divisor and lies in the input envelope. -/
theorem avg_bounds (s : State) (h : Valid s) (hne : s.count ≠ 0) :
    avgRatio s = some (s.total, s.count) ∧ 0 < s.count ∧
    -(2^63) ≤ s.total / s.count ∧ s.total / s.count < 2^63 := by
  obtain ⟨hn, _, lo, hi⟩ := h
  have hp : 0 < s.count := by omega
  refine ⟨by simp [avgRatio, hne], hp, (Int.le_ediv_iff_mul_le hp).mpr lo,
    (Int.ediv_lt_iff_lt_mul hp).mpr ?_⟩
  omega

/-- All-NULL groups leave no numerator, even after combining empty states. -/
theorem empty (s : State) (h : Valid s) (he : s.count = 0) :
    s.total = 0 ∧ finishSum s = .null ∧ avgRatio s = none := by
  simp [finishSum, avgRatio, Valid, he] at *
  omega

/-- The old prefix check fails after the second row. Only the final SUM is observed. -/
theorem cancellation :
    let pair := merge (run (2^63 - 1) 1) (run 1 1)
    Valid pair ∧ finishSum pair = .overflow ∧
      finishSum (merge pair (run (-1) 1)) = .value (2^63 - 1) := by
  unfold Valid
  decide

/-- SUM overflow must not prevent computing AVG from the same state. -/
theorem repeated_max :
    let pair := run (2^63 - 1) 2
    Valid pair ∧ finishSum pair = .overflow ∧
      avgRatio pair = some ((2^63 - 1) * 2, 2) := by
  unfold Valid
  decide

/-- Converting each argument to binary64 first would erase the difference. -/
theorem exact_half :
    avgRatio (merge (run (2^53 + 1) 1) (run (-(2^53)) 1)) = some (1, 2) := by decide

/-- FinalizeInt128Avg after scaling the absolute numerator and divisor.
The parity test corresponds to the low bit of the unsigned quotient. -/
def roundEven (n d : Nat) : Nat :=
  let q := n / d
  let twice := 2 * (n % d)
  if twice > d ∨ (twice = d ∧ q % 2 = 1) then q + 1 else q

/-- The rounded quotient is within half a unit on either side of n/d.
Equality at either boundary requires an even result. No floating-point
arithmetic or rounding of the numerator is used in this characterization. -/
theorem nearest_even (n d : Nat) (hd : 0 < d) :
    let y := roundEven n d
    2 * (d * y) ≤ 2 * n + d ∧ 2 * n ≤ 2 * (d * y) + d ∧
    ((2 * (d * y) = 2 * n + d ∨ 2 * n = 2 * (d * y) + d) → y % 2 = 0) := by
  have h := Nat.div_add_mod n d
  have r := Nat.mod_lt n hd
  simp only [roundEven]
  split
  · rw [Nat.mul_add, Nat.mul_one]
    omega
  · omega

/-- A carry into the next exponent gives exactly 2^53, which still
converts exactly to binary64. The input bounds are post-normalization. -/
theorem significand_range (n d : Nat) (hd : 0 < d)
    (lo : d * 2^52 ≤ n) (hi : n < d * 2^53) :
    2^52 ≤ roundEven n d ∧ roundEven n d ≤ 2^53 := by
  have lower : 2^52 ≤ n / d := (Nat.le_div_iff_mul_le hd).mpr (by
    rw [Nat.mul_comm]
    exact lo)
  have upper : n / d < 2^53 := (Nat.div_lt_iff_lt_mul hd).mpr (by
    rw [Nat.mul_comm]
    exact hi)
  simp only [roundEven]
  split <;> omega

/-- A width difference of 53 may leave the quotient one bit too large.
The single normalization branch in FinalizeInt128Avg restores the range
for either side of the boundary. The comparison and doubled remainder fit
in UInt128 when the scaled divisor has at most 74 bits. -/
theorem normalize (n d : Nat) (hd : 0 < d) (width : d < 2^74)
    (lo : d * 2^52 ≤ n) (hi : n < d * 2^54) :
    let divisor := if n ≥ d * 2^53 then 2 * d else d
    d * 2^53 < 2^128 ∧ 2 * (n % divisor) < 2^128 ∧
    2^52 ≤ roundEven n divisor ∧ roundEven n divisor ≤ 2^53 := by
  intro divisor
  have hb : 0 < divisor ∧ divisor ≤ 2 * d ∧
      divisor * 2^52 ≤ n ∧ n < divisor * 2^53 := by
    unfold divisor
    split <;> omega
  have := Nat.mod_lt n hb.1
  exact ⟨by omega, by omega, significand_range n divisor hb.1 hb.2.2.1 hb.2.2.2⟩

/-- Both midpoint directions and a carry across the binade boundary. -/
theorem midpoint_examples :
    roundEven (2^53 + 1) 2 = 2^52 ∧
    roundEven (2^53 + 3) 2 = 2^52 + 2 ∧
    roundEven (2^54 - 1) 2 = 2^53 := by decide

end TinylambOpt.Execution.WideIntegerAggregate
