import Std

/-!
# PaxChunk Class 2: Dictionary & LUT-Lowered Branchless Kernels

Unproved specification goals (`*.Goal : Prop`, zero `sorry`) for dictionary and
rank-ordered encodings (`kDict`, `kOpDict`, `kTileDict`, `kRleDict`, `kOpRle`,
`kPostings`), covering 3-way zero disambiguation, 256-entry packed-byte LUTs,
sorted-dictionary rank windows, and NULL-safe code-domain join probes.
-/

namespace TinylambOpt.ResearchGoals.PaxChunk.DictionaryAndLutLowering

/-- Comparison operators for order-preserving dictionary (`kOpDict` / `kOpRle`) range checks. -/
inductive DictCmpOp where
  | eq | ne | lt | le | gt | ge
  deriving DecidableEq, Repr

/-- Reference signed comparison on dictionary values. -/
def evalDictCmp (op : DictCmpOp) (lhs rhs : Int) : Bool :=
  match op with
  | .eq => lhs == rhs
  | .ne => lhs != rhs
  | .lt => decide (lhs < rhs)
  | .le => decide (lhs ≤ rhs)
  | .gt => decide (lhs > rhs)
  | .ge => decide (lhs ≥ rhs)

/-- Clamped dictionary lookup matching C++ `dict[code < ncodes ? code : 0]`. -/
def clampedDictLookup (dict : List Int) (code : Nat) : Int :=
  if code < dict.length then dict[code]?.getD 0 else dict[0]?.getD 0

/-- Logical nullable value of row `i` in a dictionary-encoded column with external `nullMask`. -/
def logicalDictRow (dict : List Int) (codes : Nat → Nat) (nullMask : BitVec 64) (i : Nat) :
    Option Int :=
  if nullMask.getLsbD i then none
  else some (clampedDictLookup dict (codes i))

/-- Logical `COUNT`, `SUM`, `MIN`, `MAX`, and `Selection` over `rc` rows of `Option Int`. -/
def optCount (xs : List (Option Int)) : Nat :=
  (xs.filter Option.isSome).length

def optSum (xs : List (Option Int)) : Int :=
  xs.foldl (fun acc o => acc + o.getD 0) 0

def optMin (xs : List (Option Int)) : Option Int :=
  xs.foldl
    (fun acc o =>
      match acc, o with
      | a, none => a
      | none, some v => some v
      | some m, some v => some (min m v))
    none

def optMax (xs : List (Option Int)) : Option Int :=
  xs.foldl
    (fun acc o =>
      match acc, o with
      | a, none => a
      | none, some v => some v
      | some m, some v => some (max m v))
    none

/-- Extract the `k`-th packed code of bit width `cw ∈ {1, 2, 4}` from a byte (MSB-first),
    matching `DictPassTableCached` in `table/pax_chunk/pax_chunk_aggregate.cpp`. -/
def extractPackedCode (cw : Nat) (byte : BitVec 8) (k : Nat) : Nat :=
  let shift := 8 - cw * (k + 1)
  let codeMask := (1 <<< cw) - 1
  ((byte.toNat >>> shift) &&& codeMask)

/-- Build the 256-entry byte-to-pass-mask LUT (`DictPassTableCached`) for `cw ∈ {1, 2, 4}`:
    bit `k` of `table[byte]` is `pass[min(code_k, ncodes)]`. -/
def dictPassLutByte (cw ncodes : Nat) (pass : Nat → Bool) (byte : BitVec 8) : BitVec 8 :=
  let perByte := 8 / cw
  (List.range perByte).foldl
    (fun acc k =>
      let code := extractPackedCode cw byte k
      let clamped := min code ncodes
      if pass clamped then acc ||| (1#8 <<< k) else acc)
    0#8

/-- Lower bound index in a sorted dictionary: smallest `idx ≤ dict.length` with `dict[idx] ≥ lit`. -/
def lowerBoundIdx (dict : List Int) (lit : Int) : Nat :=
  (dict.takeWhile (fun v => decide (v < lit))).length

/-- Upper bound index in a sorted dictionary: smallest `idx ≤ dict.length` with `dict[idx] > lit`. -/
def upperBoundIdx (dict : List Int) (lit : Int) : Nat :=
  (dict.takeWhile (fun v => decide (v ≤ lit))).length

/-- Branchless unsigned range window `[lo, hi)` test: `U(code - lo) < U(hi - lo)`. -/
def unsignedInWindow (code lo hi : BitVec 64) : Bool :=
  BitVec.ult (code - lo) (hi - lo)

/-- Rank-window lowering for a sorted dictionary (`kOpDict` / `kOpRle`):
    returns `(lo, hi, invert)` so the predicate is `invert != unsignedInWindow code lo hi`. -/
def opDictRankWindow (op : DictCmpOp) (dict : List Int) (lit : Int) :
    Nat × Nat × Bool :=
  let n := dict.length
  let lb := lowerBoundIdx dict lit
  let ub := upperBoundIdx dict lit
  match op with
  | .eq => (lb, ub, false)
  | .ne => (lb, ub, true)
  | .lt => (0, lb, false)
  | .le => (0, ub, false)
  | .gt => (ub, n, false)
  | .ge => (lb, n, false)

/-- Reference SQL `=` join predicate on two nullable values. -/
def sqlEqJoin (a b : Option Int) : Bool :=
  match a, b with
  | some x, some y => x == y
  | _, _ => false

/-- Reference SQL `IS NOT DISTINCT FROM` join predicate on two nullable values. -/
def sqlIsNotDistinctFrom (a b : Option Int) : Bool :=
  match a, b with
  | none, none => true
  | some x, some y => x == y
  | _, _ => false

-- Sanity checks on `dictPassLutByte` and `opDictRankWindow`.
#guard (dictPassLutByte 4 16 (fun c => c == 3) 0x3A#8).getLsbD 0 == true
#guard (dictPassLutByte 4 16 (fun c => c == 3) 0x3A#8).getLsbD 1 == false
#guard opDictRankWindow .eq [10, 20, 30] 20 == (1, 2, false)

/-- **Goal 3.1 (`DictThreeWayZeroDisambiguation`)**:
    In a dictionary column where out-of-range codes clamp to `0`, real dictionary
    entry `0` may hold `0`, and NULL slots store code `0` alongside `nullMask`,
    masking active lanes with `~~~nullMask` at the end disambiguates all three cases
    so `COUNT`, `SUM`, `MIN`, `MAX`, and `Selection` match the logical `Option Int` rows. -/
def DictThreeWayZeroDisambiguation.Goal : Prop :=
  ∀ (dict : List Int) (codes : Nat → Nat) (nullMask : BitVec 64)
    (pred : Int → Bool) (rc : Nat),
    rc ≤ 64 →
    let rows := (List.range rc).map (logicalDictRow dict codes nullMask)
    let rawVals := fun i => clampedDictLookup dict (codes i)
    let validIdxs := (List.range rc).filter (fun i => !(nullMask.getLsbD i))
    let rawPredIdxs := (List.range rc).filter (fun i => pred (rawVals i) && !(nullMask.getLsbD i))
    let logPredIdxs := (List.range rc).filter (fun i =>
      match logicalDictRow dict codes nullMask i with
      | some v => pred v
      | none => false)
    validIdxs.length = optCount rows ∧
    validIdxs.foldl (fun acc i => acc + rawVals i) 0 = optSum rows ∧
    validIdxs.foldl
      (fun acc i => match acc with | none => some (rawVals i) | some m => some (min m (rawVals i)))
      none = optMin rows ∧
    validIdxs.foldl
      (fun acc i => match acc with | none => some (rawVals i) | some m => some (max m (rawVals i)))
      none = optMax rows ∧
    rawPredIdxs = logPredIdxs

/-- **Goal 3.2 (`DictPassTable256ExpandExact`)**:
    For `cw ∈ {1, 2, 4}`, `perByte = 8 / cw`, and every byte `b : BitVec 8` and lane
    `k < perByte`, bit `k` of `dictPassLutByte cw ncodes pass b` equals
    `pass (min (extractPackedCode cw b k) ncodes)`. -/
def DictPassTable256ExpandExact.Goal : Prop :=
  ∀ (cw ncodes : Nat) (pass : Nat → Bool) (byte : BitVec 8) (k : Nat),
    cw ∈ ([1, 2, 4] : List Nat) →
    k < 8 / cw →
    (dictPassLutByte cw ncodes pass byte).getLsbD k =
      pass (min (extractPackedCode cw byte k) ncodes)

/-- **Goal 3.3 (`OpDictRankWindowPredicateSound`)**:
    For any strictly sorted dictionary `dict` (`dict.length < 2^64`) and any `CompareOp`
    and literal `lit : Int` (including `INT64_MIN`/`INT64_MAX`), the branchless unsigned
    range test `invert != unsignedInWindow code lo hi` on valid code `c < dict.length`
    matches `evalDictCmp op dict[c] lit`. -/
def OpDictRankWindowPredicateSound.Goal : Prop :=
  ∀ (op : DictCmpOp) (dict : List Int) (lit : Int) (c : Nat),
    dict.Pairwise (· < ·) →
    dict.length < 2 ^ 64 →
    c < dict.length →
    let (lo, hi, invert) := opDictRankWindow op dict lit
    let inWin := unsignedInWindow (BitVec.ofNat 64 c) (BitVec.ofNat 64 lo) (BitVec.ofNat 64 hi)
    (invert != inWin) = evalDictCmp op (dict[c]?.getD 0) lit

/-- **Goal 3.4 (`DictCodeJoinProbeNullSafeSound`)**:
    For a code-domain join probe over two `PaxChunk` columns with external null flags
    `(nullA, nullB)` and an injective dictionary mapping (`dictA[cA] = dictB[cB] ↔ codeMatch cA cB`),
    branchless `(!nullA && !nullB && codeMatch)` matches SQL `=`, and
    `(nullA && nullB) || (!nullA && !nullB && codeMatch)` matches SQL `IS NOT DISTINCT FROM`. -/
def DictCodeJoinProbeNullSafeSound.Goal : Prop :=
  ∀ (dictA dictB : List Int) (cA cB : Nat) (nullA nullB : Bool)
    (codeMatch : Nat → Nat → Bool),
    cA < dictA.length →
    cB < dictB.length →
    (codeMatch cA cB = (dictA[cA]?.getD 0 == dictB[cB]?.getD 0)) →
    let rowA : Option Int := if nullA then none else some (dictA[cA]?.getD 0)
    let rowB : Option Int := if nullB then none else some (dictB[cB]?.getD 0)
    ((!nullA) && (!nullB) && codeMatch cA cB) = sqlEqJoin rowA rowB ∧
    ((nullA && nullB) || ((!nullA) && (!nullB) && codeMatch cA cB)) =
      sqlIsNotDistinctFrom rowA rowB

end TinylambOpt.ResearchGoals.PaxChunk.DictionaryAndLutLowering

-- C++ references to this model or its proof.
-- table/pax_chunk/pax_chunk_aggregate.cpp
-- table/pax_chunk/pax_chunk_codecs.cpp
-- table/pax_chunk/pax_chunk_scan.cpp
-- lean/TinylambOpt/Research/CompressedJoinDict.lean
