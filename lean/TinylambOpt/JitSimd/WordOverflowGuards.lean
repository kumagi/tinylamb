import Std

/-!
Exact 64-bit machine-word overflow guards for LLVM `nsw`/`nuw` arithmetic
(`add nsw`, `sub nsw`, `add nuw`, `sub nuw`).

Proves that each branchless bit-level guard (`SignedAdd.op.test`, `SignedSub.op.test`,
`UnsignedAdd.op.test`, `UnsignedSub.op.test`) agrees identically with the exact mathematical
no-overflow domain (`defined`) over all `BitVec 64` operands. This justifies emitting
flagged LLVM `nsw`/`nuw` instructions behind the corresponding branchless overflow checks
without introducing poison.
-/

namespace TinylambOpt.JitSimd.WordOverflowGuards

abbrev W := BitVec 64

structure Op where
  raw : W → W → W
  defined : W → W → Bool
  test : W → W → Bool

def negative (v : W) : Bool := v.getLsbD 63

def signed (n : Int) : Bool := -(2 ^ 63 : Int) ≤ n && n < (2 ^ 63 : Int)

/-- A concrete machine-bit test recognizes precisely the defined domain. -/
def guardExact (o : Op) : Prop := ∀ x y, o.test x y = o.defined x y

private theorem signed_not_overflow (n : Int) :
    signed n = !((n ≥ (2 ^ 63 : Int)) || (n < -(2 ^ 63 : Int))) := by
  unfold signed
  generalize hA : decide (-(2 ^ 63 : Int) ≤ n) = A
  generalize hB : decide (n < (2 ^ 63 : Int)) = B
  generalize hC : decide (n ≥ (2 ^ 63 : Int)) = C
  generalize hD : decide (n < -(2 ^ 63 : Int)) = D
  cases A <;> cases B <;> cases C <;> cases D <;> simp_all <;> omega

namespace SignedAdd

/-- `add nsw` guarded by signed overflow sign-bit test. -/
def op : Op where
  raw := fun x y => x + y
  defined := fun x y => signed (x.toInt + y.toInt)
  test := fun x y => !(negative ((~~~(x ^^^ y)) &&& (x ^^^ (x + y))))

def GuardExact.Goal : Prop := guardExact op

private theorem defined_eq_not_saddOverflow (x y : W) :
    signed (x.toInt + y.toInt) = !x.saddOverflow y := by
  unfold signed BitVec.saddOverflow
  rw [Bool.and_eq_decide, Bool.or_eq_decide, ← decide_not]
  rw [show (2 : Int) ^ (64 - 1) = (2 : Int) ^ 63 from rfl,
    show (-(2 ^ 63) : Int) = -((2 : Int) ^ 63) from rfl]
  refine decide_eq_decide.mpr ?_
  simp only [decide_eq_true_eq]
  omega

private theorem test_bit_eq_saddOverflow (x y : W) :
    negative ((~~~(x ^^^ y)) &&& (x ^^^ (x + y))) = x.saddOverflow y := by
  unfold negative
  rw [BitVec.saddOverflow_eq]
  have e : ∀ (v : W), v.msb = v.getLsbD 63 := fun _ => rfl
  rw [e (x + y), e x, e y]
  rw [BitVec.getLsbD_and, BitVec.getLsbD_not, BitVec.getLsbD_xor,
    BitVec.getLsbD_xor, BitVec.getLsbD_add (by omega : (63 : Nat) < 64)]
  generalize BitVec.carry 63 x y false = C
  generalize x.getLsbD 63 = A
  generalize y.getLsbD 63 = B
  cases A <;> cases B <;> cases C <;> decide

theorem GuardExact.sound : GuardExact.Goal := by
  intro x y
  simp only [op]
  rw [test_bit_eq_saddOverflow, defined_eq_not_saddOverflow]

end SignedAdd

namespace SignedSub

/-- `sub nsw` guarded by differing operand signs and changed result sign. -/
def op : Op where
  raw := fun x y => x - y
  defined := fun x y => signed (x.toInt - y.toInt)
  test := fun x y => !(negative ((x ^^^ y) &&& (x ^^^ (x - y))))

def GuardExact.Goal : Prop := guardExact op

theorem GuardExact.sound : GuardExact.Goal := by
  unfold GuardExact.Goal guardExact
  dsimp [op]
  intro x y
  rw [signed_not_overflow]
  have htest : (negative ((x ^^^ y) &&& (x ^^^ (x - y)))) = BitVec.ssubOverflow x y := by
    rw [BitVec.ssubOverflow_eq]
    unfold negative
    have hx : x.msb = x.getLsbD 63 := by simp [BitVec.msb, BitVec.getMsbD]
    have hy : y.msb = y.getLsbD 63 := by simp [BitVec.msb, BitVec.getMsbD]
    have hs : (x - y).msb = (x - y).getLsbD 63 := by simp [BitVec.msb, BitVec.getMsbD]
    rw [hx, hy, hs]
    simp only [BitVec.getLsbD_and, BitVec.getLsbD_xor]
    generalize x.getLsbD 63 = a, y.getLsbD 63 = b, (x - y).getLsbD 63 = c
    cases a <;> cases b <;> cases c <;> rfl
  rw [htest]
  rfl

end SignedSub

namespace UnsignedAdd

/-- `add nuw` guarded by unsigned carry wrap check `x ≤ x + y`. -/
def op : Op where
  raw := fun x y => x + y
  defined := fun x y => x.toNat + y.toNat < 2 ^ 64
  test := fun x y => decide (x ≤ x + y)

def GuardExact.Goal : Prop := guardExact op

theorem GuardExact.sound : GuardExact.Goal := by
  unfold GuardExact.Goal guardExact
  dsimp [op]
  intro x y
  by_cases h : x.toNat + y.toNat < 2 ^ 64
  · have hmod : (x.toNat + y.toNat) % 2 ^ 64 = x.toNat + y.toNat := Nat.mod_eq_of_lt h
    simp [h, BitVec.le_def, BitVec.toNat_add, hmod, show x.toNat ≤ x.toNat + y.toNat by omega]
  · have hge : 2 ^ 64 ≤ x.toNat + y.toNat := by omega
    have hmod : (x.toNat + y.toNat) % 2 ^ 64 = x.toNat + y.toNat - 2 ^ 64 := by
      rw [Nat.mod_eq_sub_mod hge]
      exact Nat.mod_eq_of_lt (by omega)
    have hle : ¬ x.toNat ≤ (x.toNat + y.toNat - 2 ^ 64) := by omega
    simp [h, BitVec.le_def, BitVec.toNat_add, hmod, hle]

end UnsignedAdd

namespace UnsignedSub

/-- `sub nuw` guarded by unsigned borrow check `x - y ≤ x`. -/
def op : Op where
  raw := fun x y => x - y
  defined := fun x y => y.toNat ≤ x.toNat
  test := fun x y => decide (x - y ≤ x)

def GuardExact.Goal : Prop := guardExact op

theorem GuardExact.sound : GuardExact.Goal := by
  unfold GuardExact.Goal guardExact
  dsimp [op]
  intro x y
  by_cases h : y.toNat ≤ x.toNat
  · have hmod : (2 ^ 64 - y.toNat + x.toNat) % 2 ^ 64 = x.toNat - y.toNat := by
      rw [show 2 ^ 64 - y.toNat + x.toNat = 2 ^ 64 + (x.toNat - y.toNat) by omega]
      rw [Nat.add_mod_left, Nat.mod_eq_of_lt]
      omega
    simp [h, BitVec.le_def, BitVec.toNat_sub, hmod, show x.toNat - y.toNat ≤ x.toNat by omega]
  · have hlt : x.toNat < y.toNat := by omega
    have hmod : (2 ^ 64 - y.toNat + x.toNat) % 2 ^ 64 = 2 ^ 64 - y.toNat + x.toNat := by
      exact Nat.mod_eq_of_lt (by omega)
    have hle : ¬ 2 ^ 64 - y.toNat + x.toNat ≤ x.toNat := by omega
    simp [h, BitVec.le_def, BitVec.toNat_sub, hmod, hle]

end UnsignedSub

end TinylambOpt.JitSimd.WordOverflowGuards
