import Std
import Std.Tactic.BVDecide

/-!
# PaxChunk Class 1: Fixed-Width & Bit-Sliced Branchless Kernels

Formal specifications and machine-checked proofs for fixed-width and bit-sliced
`PaxChunk` encodings (`kPlain`, `kConst`, `kForBp`, `kBitWeave`, `kBp128`,
`kSimdFor`, `kByteSlice`, `kPBitS`, `kBitmap`), covering:

1. `forBp_roundtrip_and_no_poison`: poison-free shift width and exact bit-packed
   FOR/BP offset roundtrip.
2. `wideLoad_tail_bounds_sound`: SIMD wide-load and 8-byte tail-load bounds
   without out-of-bounds reads.
3. `forBp_predicate_shift_sound`: equivalence of shifted/saturated offset
   predicates against direct signed integer comparisons.
4. `byteslice_pbits_compareMask_sound`: vertical MSB-to-LSB bit-sliced signed
   comparison with external null-mask rejection.
-/

namespace TinylambOpt.Storage.PaxChunk.FixedWidthBranchless

/-- SQL comparison operators pushed down into compressed fixed-width scans. -/
inductive CompareOp where
  | eq | ne | lt | le | gt | ge
  deriving DecidableEq, Repr

/-- Reference signed integer comparison. -/
def evalCompare (op : CompareOp) (lhs rhs : Int) : Bool :=
  match op with
  | .eq => lhs == rhs
  | .ne => lhs != rhs
  | .lt => decide (lhs < rhs)
  | .le => decide (lhs ≤ rhs)
  | .gt => decide (lhs > rhs)
  | .ge => decide (lhs ≥ rhs)

/-- Poison-free bitmask for width `w ∈ [0, 64]`: avoids `1ULL << 64` UB/poison
    by guarding `w == 64` (matching LLVM `lshr`/`shl` shift `< 64` contract). -/
def safeWidthMask (w : Nat) : BitVec 64 :=
  if w ≥ 64 then ~~~0#64 else (1#64 <<< w) - 1#64

/-- Unpack an unsigned `w`-bit offset from a 64-bit word at bit position `bitPos < 64`
    when `bitPos + w ≤ 64`. -/
def unpackForBpOffset (word : BitVec 64) (bitPos w : Nat) : BitVec 64 :=
  (word >>> bitPos) &&& safeWidthMask w

/-- Reconstruct a signed value from `base` and packed `w`-bit offset. -/
def decodeForBp (base : BitVec 64) (word : BitVec 64) (bitPos w : Nat) : BitVec 64 :=
  base + unpackForBpOffset word bitPos w

/-- Byte offset of row `i` inside a byte-packed FOR/BP payload (`header = 8` bytes,
    `bpv` bytes per value). -/
def rowByteOffset (bpv i : Nat) : Nat :=
  8 + i * bpv

/-- Reduced predicate on unsigned offset `off ∈ [0, 2^w - 1]` obtained by shifting
    `base + off <op> lit` to `off <op> (lit - base)` with out-of-range saturation. -/
def evalShiftedForPredicate (op : CompareOp) (base lit : Int) (w : Nat) (off : Nat) : Bool :=
  let delta := lit - base
  let maxOff : Int := (2 ^ w : Nat) - 1
  match op with
  | .eq => if delta < 0 || delta > maxOff then false else (off : Int) == delta
  | .ne => if delta < 0 || delta > maxOff then true else (off : Int) != delta
  | .lt => if delta ≤ 0 then false else if delta > maxOff then true else decide ((off : Int) < delta)
  | .le => if delta < 0 then false else if delta ≥ maxOff then true else decide ((off : Int) ≤ delta)
  | .gt => if delta < 0 then true else if delta ≥ maxOff then false else decide ((off : Int) > delta)
  | .ge => if delta ≤ 0 then true else if delta > maxOff then false else decide ((off : Int) ≥ delta)

/-- Offset-binary sign-flipped key for a signed 64-bit value (used by `kByteSlice` / `kPBitS`):
    flipping bit 63 turns signed order into unsigned order. -/
def signedToOrderKey (x : BitVec 64) : BitVec 64 :=
  x ^^^ 0x8000000000000000#64

/-- Build a 64-bit mask from a per-lane predicate. -/
def mkBitMask64 (f : Nat → Bool) : BitVec 64 :=
  (List.range 64).foldl (fun acc i => if f i then acc ||| (1#64 <<< i) else acc) 0#64

/-- Bit-plane `k` (`0` = MSB, `63` = LSB) across 64 lanes for an array of 64-bit values. -/
def bitPlane (vals : Nat → BitVec 64) (k : Nat) : BitVec 64 :=
  mkBitMask64 (fun i => (signedToOrderKey (vals i)).getLsbD (63 - k))

/-- 64-row parallel MSB-to-LSB bit-sliced comparison (`ltMask`, `eqMask`) against a
    constant `lit`, matching `kByteSlice` / `kPBitS` vertical scan kernels. -/
def bitSliceCompareState (vals : Nat → BitVec 64) (lit : BitVec 64) : BitVec 64 × BitVec 64 :=
  let litKey := signedToOrderKey lit
  (List.range 64).foldl
    (fun (st : BitVec 64 × BitVec 64) (k : Nat) =>
      let (ltMask, eqMask) := st
      let plane := bitPlane vals k
      let litBitMask : BitVec 64 := if litKey.getLsbD (63 - k) then ~~~0#64 else 0#64
      let lt' := ltMask ||| (eqMask &&& ~~~plane &&& litBitMask)
      let eq' := eqMask &&& ~~~(plane ^^^ litBitMask)
      (lt', eq'))
    (0#64, ~~~0#64)

-- Sanity checks on `safeWidthMask` and `evalShiftedForPredicate`.
#guard safeWidthMask 0 == 0#64
#guard safeWidthMask 8 == 0xFF#64
#guard safeWidthMask 64 == ~~~0#64
#guard evalShiftedForPredicate .lt 100 95 8 0 == false
#guard evalShiftedForPredicate .ge 100 95 8 0 == true

/-- **Goal 2.1 (`ForBpRoundtripAndNoPoison`)**:
    For any bit width `w ≤ 64`, bit offset `bitPos` with `bitPos + w ≤ 64`, base
    `base : BitVec 64`, and offset `off : BitVec 64` fitting in `w` bits
    (`off &&& ~~~safeWidthMask w = 0#64`), the shift amount is strictly `< 64`
    (LLVM poison-free) and `decodeForBp` recovers `base + off` exactly. -/
def ForBpRoundtripAndNoPoison.Goal : Prop :=
  ∀ (base off : BitVec 64) (bitPos w : Nat),
    w ≤ 64 →
    bitPos < 64 →
    bitPos + w ≤ 64 →
    (off &&& ~~~safeWidthMask w) = 0#64 →
    let packedWord := off <<< bitPos
    decodeForBp base packedWord bitPos w = base + off

/-- **Goal 2.2 (`WideLoadTailBoundsSound`)**:
    For `bpv ∈ [1, 8]`, `rc ≥ 1`, and a payload region of length `regLen ≥ 8 + rc * bpv`,
    every 16-byte/32-byte SIMD wide load guarded by `rowByteOffset bpv i + loadWidth ≤ regLen`
    and every tail 8-byte load guarded by `rowByteOffset bpv i + 8 ≤ regLen` stays strictly
    within `[8, regLen]`, while the remaining tail (`rowByteOffset bpv i + 8 > regLen`)
    covers at most `7` bytes and is handled safely by byte-wise fallback without OOB read. -/
def WideLoadTailBoundsSound.Goal : Prop :=
  ∀ (bpv rc regLen loadWidth i : Nat),
    1 ≤ bpv → bpv ≤ 8 →
    loadWidth ∈ ([16, 32] : List Nat) →
    8 + rc * bpv ≤ regLen →
    i < rc →
    (rowByteOffset bpv i + loadWidth ≤ regLen →
      8 ≤ rowByteOffset bpv i ∧ rowByteOffset bpv i + loadWidth ≤ regLen) ∧
    (rowByteOffset bpv i + 8 > regLen →
      rowByteOffset bpv i + bpv ≤ regLen ∧ regLen - rowByteOffset bpv i < 8)

/-- **Goal 2.3 (`ForBpPredicateShiftSound`)**:
    For any `CompareOp`, signed `base`, `lit`, width `w ≤ 64`, and unsigned offset
    `off < 2^w`, the shifted/saturated predicate `evalShiftedForPredicate op base lit w off`
    is equivalent to `evalCompare op (base + off) lit`. -/
def ForBpPredicateShiftSound.Goal : Prop :=
  ∀ (op : CompareOp) (base lit : Int) (w off : Nat),
    w ≤ 64 →
    off < 2 ^ w →
    evalShiftedForPredicate op base lit w off = evalCompare op (base + (off : Int)) lit

/-- **Goal 2.4 (`ByteSlicePbitsCompareMaskSound`)**:
    The 64-row vertical bit-slice scan (`bitSliceCompareState`) masked with `~~~nullMask`
    produces exact per-lane signed `<` and `=` results (respecting SQL NULL rejection)
    for all 64 lanes `i < 64`. -/
def ByteSlicePbitsCompareMaskSound.Goal : Prop :=
  ∀ (vals : Nat → BitVec 64) (lit nullMask : BitVec 64) (i : Nat),
    i < 64 →
    let (ltMask, eqMask) := bitSliceCompareState vals lit
    (ltMask &&& ~~~nullMask).getLsbD i =
      (!(nullMask.getLsbD i) && BitVec.slt (vals i) lit) ∧
    (eqMask &&& ~~~nullMask).getLsbD i =
      (!(nullMask.getLsbD i) && (vals i == lit))

/-! ## Helper lemmas -/

private theorem allOnes64_getLsbD (i : Nat) (hi : i < 64) :
    (18446744073709551615#64).getLsbD i = true := by
  have h : (18446744073709551615#64) = ~~~0#64 := rfl
  rw [h, BitVec.getLsbD_not, BitVec.getLsbD_zero]
  simp [hi]

private theorem safeWidthMask_getLsbD (w i : Nat) (hw : w ≤ 64) (hi : i < 64) :
    (safeWidthMask w).getLsbD i = decide (i < w) := by
  unfold safeWidthMask
  by_cases h64 : w = 64
  · subst h64
    simp only [ge_iff_le, Nat.le_refl, ↓reduceIte, hi, decide_true]
    rw [BitVec.getLsbD_not, BitVec.getLsbD_zero]
    simp [hi]
  · have hlt : w < 64 := by omega
    have hge : ¬(w ≥ 64) := by omega
    simp only [hge, ↓reduceIte]
    have hpow : (1#64 <<< w) - 1#64 = BitVec.ofNat 64 (2 ^ w - 1) := by
      apply BitVec.eq_of_toNat_eq
      have h1 : (1#64 <<< w).toNat = 2 ^ w := by
        simp only [BitVec.toNat_shiftLeft, BitVec.toNat_ofNat]
        have hmod1 : (1 : Nat) % 2 ^ 64 = 1 := Nat.mod_eq_of_lt (by decide)
        rw [hmod1, Nat.shiftLeft_eq, Nat.one_mul]
        exact Nat.mod_eq_of_lt (Nat.pow_lt_pow_right (by decide : 1 < 2) hlt)
      have hpos : 1 ≤ 2 ^ w := Nat.one_le_two_pow
      have h2 : (1#64 <<< w).toNat ≥ 1 := by omega
      rw [BitVec.toNat_sub]
      simp only [BitVec.toNat_ofNat]
      have hlt264 : 2 ^ w < 2 ^ 64 := Nat.pow_lt_pow_right (by decide : 1 < 2) hlt
      rw [h1]
      have hmod1 : (1 : Nat) % 2 ^ 64 = 1 := Nat.mod_eq_of_lt (by decide)
      rw [hmod1]
      omega
    rw [hpow, BitVec.getLsbD_ofNat]
    simp only [hi, decide_true, Bool.true_and, Nat.testBit_two_pow_sub_one]

private theorem mkBitMask64_foldl_step (f : Nat → Bool) (xs : List Nat)
    (acc : BitVec 64) (i : Nat) (hi : i < 64) (hxs : ∀ x ∈ xs, x < 64) :
    (xs.foldl (fun a j => if f j then a ||| (1#64 <<< j) else a) acc).getLsbD i =
      (acc.getLsbD i || (decide (i ∈ xs) && f i)) := by
  induction xs generalizing acc with
  | nil => simp
  | cons x xs ih =>
    have hx64 : x < 64 := hxs x (by simp)
    have hxs' : ∀ y ∈ xs, y < 64 := fun y hy => hxs y (by simp [hy])
    rw [List.foldl_cons, ih _ hxs']
    by_cases hfx : f x
    · simp only [hfx, ↓reduceIte, BitVec.getLsbD_or, BitVec.getLsbD_shiftLeft,
                 BitVec.getLsbD_one, hi, decide_true, Bool.true_and, List.mem_cons]
      by_cases hix : i = x
      · subst hix; simp [hx64, hfx]
      · have hne : ¬(i < x) → i - x ≠ 0 := by omega
        by_cases hlt : i < x
        · simp [hlt, hix]
        · simp [hlt, hne hlt, hix]
    · simp only [hfx, Bool.false_eq_true, ↓reduceIte, List.mem_cons]
      by_cases hix : i = x
      · subst hix; simp [hfx]
      · simp [hix]

private theorem mkBitMask64_getLsbD (f : Nat → Bool) (i : Nat) (hi : i < 64) :
    (mkBitMask64 f).getLsbD i = f i := by
  unfold mkBitMask64
  rw [mkBitMask64_foldl_step f (List.range 64) 0#64 i hi (fun x hx => List.mem_range.mp hx)]
  simp [List.mem_range, hi]

private theorem signedToOrderKey_lt_iff (x y : BitVec 64) :
    BitVec.ult (signedToOrderKey x) (signedToOrderKey y) = BitVec.slt x y := by
  unfold signedToOrderKey
  bv_decide

private theorem signedToOrderKey_eq_iff (x y : BitVec 64) :
    (signedToOrderKey x == signedToOrderKey y) = (x == y) := by
  unfold signedToOrderKey
  bv_decide

private theorem toNat_div_step (m : BitVec 64) (n : Nat) (hn : n < 64) :
    m.toNat / 2 ^ (63 - n) =
      2 * (m.toNat / 2 ^ (64 - n)) + (if m.getLsbD (63 - n) then 1 else 0) := by
  have hpow : 2 ^ (64 - n) = 2 ^ (63 - n) * 2 := by
    have h64 : 64 - n = (63 - n) + 1 := by omega
    rw [h64, Nat.pow_succ]
  have hdiv : m.toNat / 2 ^ (64 - n) = (m.toNat / 2 ^ (63 - n)) / 2 := by
    rw [hpow, Nat.div_div_eq_div_mul]
  have hbit : m.getLsbD (63 - n) = decide ((m.toNat / 2 ^ (63 - n)) % 2 = 1) := by
    rw [BitVec.getLsbD_eq_getElem (by omega), BitVec.getElem_eq_testBit_toNat,
        Nat.testBit_eq_decide_div_mod_eq]
  rw [hdiv, hbit]
  generalize m.toNat / 2 ^ (63 - n) = q
  by_cases hmod : q % 2 = 1 <;> simp [hmod] <;> omega

/-- Bitwise prefix invariant for `bitSliceCompareState`:
    after `n` MSB-to-LSB steps (`n ≤ 64`), lane `i` of `(ltMask, eqMask)` equals
    comparing the top `n` bits `toNat / 2^(64 - n)` of `signedToOrderKey (vals i)` and
    `signedToOrderKey lit`. -/
private theorem bitSliceCompare_prefix_invariant
    (vals : Nat → BitVec 64) (lit : BitVec 64) (i : Nat) (hi : i < 64) :
    ∀ n : Nat, n ≤ 64 →
      let x := signedToOrderKey (vals i)
      let y := signedToOrderKey lit
      let st := (List.range n).foldl
        (fun (st : BitVec 64 × BitVec 64) (k : Nat) =>
          let (ltMask, eqMask) := st
          let plane := bitPlane vals k
          let litBitMask : BitVec 64 :=
            if y.getLsbD (63 - k) then ~~~0#64 else 0#64
          let lt' := ltMask ||| (eqMask &&& ~~~plane &&& litBitMask)
          let eq' := eqMask &&& ~~~(plane ^^^ litBitMask)
          (lt', eq'))
        (0#64, ~~~0#64)
      st.1.getLsbD i = decide (x.toNat / 2 ^ (64 - n) < y.toNat / 2 ^ (64 - n)) ∧
      st.2.getLsbD i = decide (x.toNat / 2 ^ (64 - n) = y.toNat / 2 ^ (64 - n))
  | 0, _ => by
    dsimp only
    have hx : (signedToOrderKey (vals i)).toNat < 2 ^ 64 := BitVec.isLt _
    have hy : (signedToOrderKey lit).toNat < 2 ^ 64 := BitVec.isLt _
    simp [Nat.div_eq_of_lt hx, Nat.div_eq_of_lt hy]
    exact allOnes64_getLsbD i hi
  | n + 1, hn => by
    have hlt64 : n < 64 := by omega
    have hn' : n ≤ 64 := by omega
    have ih := bitSliceCompare_prefix_invariant vals lit i hi n hn'
    dsimp only at ih ⊢
    rw [List.range_succ, List.foldl_append, List.foldl_cons, List.foldl_nil]
    dsimp only
    rcases ih with ⟨ihLt, ihEq⟩
    have hPlane : (bitPlane vals n).getLsbD i = (signedToOrderKey (vals i)).getLsbD (63 - n) := by
      unfold bitPlane
      exact mkBitMask64_getLsbD _ i hi
    have hStepX := toNat_div_step (signedToOrderKey (vals i)) n hlt64
    have hStepY := toNat_div_step (signedToOrderKey lit) n hlt64
    have h64sub : 64 - (n + 1) = 63 - n := by omega
    simp only [BitVec.getLsbD_or, BitVec.getLsbD_and, BitVec.getLsbD_not,
               BitVec.getLsbD_xor, hi, decide_true, Bool.true_and, hPlane, ihLt, ihEq,
               h64sub, hStepX, hStepY]
    have hAll : (18446744073709551615#64).getLsbD i = true := allOnes64_getLsbD i hi
    generalize (signedToOrderKey (vals i)).toNat / 2 ^ (64 - n) = a at *
    generalize (signedToOrderKey lit).toNat / 2 ^ (64 - n) = b at *
    cases (signedToOrderKey (vals i)).getLsbD (63 - n) <;>
      cases (signedToOrderKey lit).getLsbD (63 - n) <;>
      simp [hAll] <;>
      by_cases hCmp : a < b <;> by_cases hEq : a = b <;>
      simp [hCmp, hEq] <;> omega

/-! ## Proofs of the 4 Goals -/

/-- Proof of Goal 2.1 (`ForBpRoundtripAndNoPoison.Goal`). -/
theorem forBp_roundtrip_and_no_poison : ForBpRoundtripAndNoPoison.Goal := by
  intro base off bitPos w hw hPos hSum hMask
  dsimp only
  unfold decodeForBp unpackForBpOffset
  congr 1
  apply BitVec.eq_of_getLsbD_eq
  intro i hi
  rw [BitVec.getLsbD_and, safeWidthMask_getLsbD w i hw hi,
      BitVec.getLsbD_ushiftRight, BitVec.getLsbD_shiftLeft]
  by_cases hiw : i < w
  · have hsum64 : bitPos + i < 64 := by omega
    have hnotlt : ¬(bitPos + i < bitPos) := by omega
    have hsub : bitPos + i - bitPos = i := by omega
    simp [hiw, hsum64, hnotlt, hsub]
  · have h0 := congrArg (fun bv : BitVec 64 => bv.getLsbD i) hMask
    rw [BitVec.getLsbD_and, BitVec.getLsbD_not, safeWidthMask_getLsbD w i hw hi,
        BitVec.getLsbD_zero] at h0
    simp only [hi, decide_true, hiw, decide_false, Bool.not_false, Bool.and_true] at h0
    simp [hiw, h0]

/-- Proof of Goal 2.2 (`WideLoadTailBoundsSound.Goal`). -/
theorem wideLoad_tail_bounds_sound : WideLoadTailBoundsSound.Goal := by
  intro bpv rc regLen loadWidth i hBpvLo hBpvHi _ hReg hIdx
  unfold rowByteOffset at *
  constructor
  · intro hGuard
    omega
  · intro hTail
    have hStep : 8 + i * bpv + bpv ≤ regLen := by
      have hmul : (i + 1) * bpv ≤ rc * bpv := Nat.mul_le_mul_right bpv hIdx
      rw [Nat.add_mul, Nat.one_mul] at hmul
      omega
    omega

/-- Proof of Goal 2.3 (`ForBpPredicateShiftSound.Goal`). -/
theorem forBp_predicate_shift_sound : ForBpPredicateShiftSound.Goal := by
  intro op base lit w off _ hOff
  have hOffInt : (off : Int) < ((2 ^ w : Nat) : Int) := Int.ofNat_lt.mpr hOff
  have hNonNeg : (0 : Int) ≤ (off : Int) := Int.natCast_nonneg off
  simp only [evalShiftedForPredicate, evalCompare]
  generalize ((2 ^ w : Nat) : Int) = M at hOffInt ⊢
  cases op <;> (repeat' split) <;>
    (apply Bool.eq_iff_iff.mpr; simp_all; try omega)

/-- Proof of Goal 2.4 (`ByteSlicePbitsCompareMaskSound.Goal`). -/
theorem byteslice_pbits_compareMask_sound : ByteSlicePbitsCompareMaskSound.Goal := by
  intro vals lit nullMask i hi
  dsimp only
  have hInv := bitSliceCompare_prefix_invariant vals lit i hi 64 (Nat.le_refl 64)
  dsimp only at hInv
  simp only [Nat.sub_self, Nat.pow_zero, Nat.div_one] at hInv
  rcases hInv with ⟨hLt, hEq⟩
  unfold bitSliceCompareState
  rw [BitVec.getLsbD_and, BitVec.getLsbD_not, BitVec.getLsbD_and, BitVec.getLsbD_not]
  simp only [hi, decide_true, Bool.true_and, hLt, hEq]
  have hUlt : decide ((signedToOrderKey (vals i)).toNat < (signedToOrderKey lit).toNat) =
      BitVec.slt (vals i) lit := by
    rw [← signedToOrderKey_lt_iff]
    rfl
  have hBeq : decide ((signedToOrderKey (vals i)).toNat = (signedToOrderKey lit).toNat) =
      (vals i == lit) := by
    rw [← signedToOrderKey_eq_iff]
    by_cases h : (signedToOrderKey (vals i)).toNat = (signedToOrderKey lit).toNat
    · have hBv : signedToOrderKey (vals i) = signedToOrderKey lit := BitVec.eq_of_toNat_eq h
      simp [hBv]
    · have hBv : signedToOrderKey (vals i) ≠ signedToOrderKey lit :=
        fun heq => h (congrArg BitVec.toNat heq)
      simp [h, hBv]
  rw [hUlt, hBeq]
  cases nullMask.getLsbD i <;> simp

end TinylambOpt.Storage.PaxChunk.FixedWidthBranchless

-- C++ references to this model or its proof.
-- table/pax_chunk/pax_chunk_aggregate.cpp
-- table/pax_chunk/pax_chunk_codecs.cpp
-- table/pax_chunk/pax_chunk_scan.cpp
