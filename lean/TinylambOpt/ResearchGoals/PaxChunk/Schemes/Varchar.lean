import TinylambOpt.ResearchGoals.PaxChunk.NullAndMaskSemantics

/-!
# PaxChunk Schemes — Family G: Varchar / String Codecs (4 Dedicated Schemes + Multi-Type Arms)

Unproved specification goals (`*.Goal : Prop`, zero `sorry`) for the 4 dedicated
varchar encodings in `PaxChunk::Scheme`, plus the varchar arms of shared schemes:
- `15: kFsst`
- `21: kFrontCode`
- `64: kTemplate`
- `65: kDStream`
- Plus varchar-arm specifications for `kPlain`, `kConst`, `kDict`, `kOpDict`, `kDictX`.
-/

namespace TinylambOpt.ResearchGoals.PaxChunk.Schemes.Varchar

open TinylambOpt.ResearchGoals.PaxChunk.NullAndMaskSemantics

/-- Helper: build a 64-bit mask from a lane predicate. -/
def mkMask64 (f : Nat → Bool) : BitVec 64 :=
  (List.range 64).foldl
    (fun acc i => if f i then acc ||| (1#64 <<< i) else acc)
    0#64

/-- Reference 3VL string predicate evaluation on `Option (List UInt8)`. -/
def evalBytesPred3vl (pred : List UInt8 → Bool) : Option (List UInt8) → SqlBool
  | none => .tNull
  | some s => if pred s then .tTrue else .tFalse

/-- FSST / DStream code token: either an escaped literal byte (code `0` + byte) or a
    symbol index `1..nsym`. -/
inductive SymToken where
  | lit (b : UInt8) : SymToken
  | sym (idx : Nat) : SymToken
  deriving Repr, DecidableEq

/-- Decode a token stream against a 1-indexed symbol table (`syms[idx - 1]`). -/
def decodeSymTokens (syms : List (List UInt8)) (toks : List SymToken) : List UInt8 :=
  toks.foldl
    (fun acc t =>
      match t with
      | .lit b => acc ++ [b]
      | .sym idx => acc ++ (syms[idx - 1]?.getD []))
    []

/-- Front-coding entry: `(prefixLen, suffixBytes)`. -/
structure FrontCodeEntry where
  plen : Nat
  suffix : List UInt8
  deriving Repr, DecidableEq

/-- Reconstruct a front-coded block of strings starting from `prev = []`. -/
def decodeFrontBlock (entries : List FrontCodeEntry) : List (List UInt8) :=
  (entries.foldl (fun (st : List (List UInt8) × List UInt8) e =>
    let cur := (st.2.take e.plen) ++ e.suffix
    (st.1 ++ [cur], cur)) ([], [])).1

/-- Render a natural number `v` as a fixed-width `w`-digit ASCII string (zero-padded). -/
def formatFixedDigits (w v : Nat) : List UInt8 :=
  (List.range w).reverse.map (fun k =>
    UInt8.ofNat (48 + ((v / (10 ^ k)) % 10)))

/-- Render a `kTemplate` row from literal segments (`lits.length = nseg + 1`) and
    `(width, digitVal)` pairs (`segs.length = nseg`). -/
def renderTemplate (lits : List (List UInt8)) (segs : List (Nat × Nat)) : List UInt8 :=
  let head := lits[0]?.getD []
  (List.range segs.length).foldl
    (fun acc k =>
      let sw := segs[k]?.getD (0, 0)
      acc ++ formatFixedDigits sw.1 sw.2 ++ (lits[k + 1]?.getD []))
    head

-- ============================================================================
-- Scheme 15: kFsst (Fast Static Symbol Table: Code 0 = Escape, 1..nsym = Symbol)
-- ============================================================================

/-- **Goal (`Fsst_DecodeConcatHomomorphism`)**:
    Decoding a concatenated `kFsst` token stream equals concatenating the decoded
    halves, so `FsstDecodeView` over `[offsets[i], offsets[i+1])` is independent of
    neighboring strings. -/
def Fsst_DecodeConcatHomomorphism.Goal : Prop :=
  ∀ (syms : List (List UInt8)) (t1 t2 : List SymToken),
    decodeSymTokens syms (t1 ++ t2) =
      decodeSymTokens syms t1 ++ decodeSymTokens syms t2

/-- **Goal (`Fsst_SymbolLengthBound`)**:
    When every symbol in the `kFsst` table has length `1 ≤ len ≤ 8`, decoding `m`
    tokens produces at most `8 * m` bytes (bounding the stack decode buffer). -/
def Fsst_SymbolLengthBound.Goal : Prop :=
  ∀ (syms : List (List UInt8)) (toks : List SymToken),
    (∀ s : List UInt8, s ∈ syms → 1 ≤ s.length ∧ s.length ≤ 8) →
    (decodeSymTokens syms toks).length ≤ 8 * toks.length

/-- **Goal (`Fsst_NullMaskExcludesEmptyString`)**:
    Even when NULL varchar slots encode an empty code slice (decoding to `""`),
    applying `AndNotColumnNulls` (`&&& ~~~nullMask`) prevents NULL rows from matching
    `s = ""` or `s ≠ "foo"`. -/
def Fsst_NullMaskExcludesEmptyString.Goal : Prop :=
  ∀ (pred : List UInt8 → Bool) (strs : Nat → List UInt8) (nullMask : BitVec 64) (i : Nat),
    i < 64 →
    let raw := fun j => if nullMask.getLsbD j then [] else strs j
    let rawMask := mkMask64 (fun j => pred (raw j))
    (rawMask &&& ~~~nullMask).getLsbD i =
      (evalBytesPred3vl pred (if nullMask.getLsbD i then none else some (strs i))).inWhere

-- ============================================================================
-- Scheme 21: kFrontCode (Incremental Prefix Coding + Restart Table + Sorted Flag)
-- ============================================================================

/-- **Goal (`FrontCode_BlockDecodeLengthExact`)**:
    Decoding a `kFrontCode` restart block of `m` entries produces exactly `m` strings,
    and entry `0` has `plen = 0` so each restart block decodes independently. -/
def FrontCode_BlockDecodeLengthExact.Goal : Prop :=
  ∀ (entries : List FrontCodeEntry),
    (decodeFrontBlock entries).length = entries.length

/-- **Goal (`FrontCode_SortedFlagEnablesBinarySearch`)**:
    When bit 15 (the sortedness flag) is set on a `kFrontCode` region so decoded
    strings are lexicographically non-decreasing, any equality or range predicate
    `lo ≤ s ≤ hi` selects a contiguous row interval `[rLo, rHi)` discoverable by
    binary search over the restart anchors. -/
def FrontCode_SortedFlagEnablesBinarySearch.Goal : Prop :=
  ∀ (strs : List String) (lo hi : String),
    (∀ i j : Nat, i ≤ j → j < strs.length → strs[i]?.getD "" ≤ strs[j]?.getD "") →
    ∃ rLo rHi : Nat,
      rLo ≤ rHi ∧ rHi ≤ strs.length ∧
      ∀ i : Nat, i < strs.length →
        decide (lo ≤ strs[i]?.getD "" ∧ strs[i]?.getD "" ≤ hi) =
          decide (rLo ≤ i ∧ i < rHi)

/-- **Goal (`FrontCode_NullAwarePredicateMask`)**:
    Clearing `nullMask` after `kFrontCode` compressed-domain lookup matches 3VL
    `WHERE` semantics even when NULL rows are stored as empty strings `""`. -/
def FrontCode_NullAwarePredicateMask.Goal : Prop :=
  ∀ (pred : List UInt8 → Bool) (strs : Nat → List UInt8) (nullMask : BitVec 64) (i : Nat),
    i < 64 →
    let rawMask := mkMask64 (fun j => pred (strs j))
    (rawMask &&& ~~~nullMask).getLsbD i =
      (evalBytesPred3vl pred (if nullMask.getLsbD i then none else some (strs i))).inWhere

-- ============================================================================
-- Scheme 64: kTemplate (Literal Skeleton + Fixed-Width 1..18 ASCII Digit Runs + Exc)
-- ============================================================================

/-- **Goal (`Template_FixedDigitWidthInjective`)**:
    For fixed digit width `1 ≤ w ≤ 18` and two numbers `a, b < 10^w`,
    `formatFixedDigits w a = formatFixedDigits w b ↔ a = b`, justifying exact
    integer-domain equality pushdown on each digit segment without rendering strings. -/
def Template_FixedDigitWidthInjective.Goal : Prop :=
  ∀ (w a b : Nat),
    1 ≤ w → w ≤ 18 →
    a < 10 ^ w → b < 10 ^ w →
    (formatFixedDigits w a = formatFixedDigits w b ↔ a = b)

/-- **Goal (`Template_SkeletonEqualityFold`)**:
    If a query constant `target` matches the `kTemplate` literal skeleton with parsed
    digit segments `targetVals`, then for every conforming row (`onTemplate = true`),
    `renderTemplate lits rowSegs = target` holds if and only if every digit segment
    `k` satisfies `rowVal[k] = targetVals[k]`. -/
def Template_SkeletonEqualityFold.Goal : Prop :=
  ∀ (lits : List (List UInt8)) (widths aVals bVals : List Nat),
    lits.length = widths.length + 1 →
    aVals.length = widths.length →
    bVals.length = widths.length →
    (∀ k : Nat, k < widths.length →
      1 ≤ widths[k]?.getD 0 ∧ widths[k]?.getD 0 ≤ 18 ∧
      aVals[k]?.getD 0 < 10 ^ (widths[k]?.getD 0) ∧
      bVals[k]?.getD 0 < 10 ^ (widths[k]?.getD 0)) →
    (renderTemplate lits (widths.zip aVals) = renderTemplate lits (widths.zip bVals) ↔
      aVals = bVals)

/-- **Goal (`Template_NullAndExceptionMerge`)**:
    Combining `kTemplate` conforming-row segment conjunctions (`onTemplate`) with
    plain-string exception evaluation (`~~~onTemplate`) and clearing `nullMask`
    matches row-wise 3VL `WHERE` semantics at every lane `i < 64`. -/
def Template_NullAndExceptionMerge.Goal : Prop :=
  ∀ (pred : List UInt8 → Bool) (tplStr excStr : Nat → List UInt8)
    (onTpl nullMask : BitVec 64) (i : Nat),
    i < 64 →
    let val := fun j => if onTpl.getLsbD j then tplStr j else excStr j
    let merged := (mkMask64 (fun j => pred (tplStr j)) &&& onTpl) |||
                  (mkMask64 (fun j => pred (excStr j)) &&& ~~~onTpl)
    (merged &&& ~~~nullMask).getLsbD i =
      (evalBytesPred3vl pred (if nullMask.getLsbD i then none else some (val i))).inWhere

-- ============================================================================
-- Scheme 65: kDStream (Deterministic Greedy Symbol Stream + 16-Row Restart + Exc)
-- ============================================================================

/-- **Goal (`DStream_GreedyCanonicalCodeEquality`)**:
    Because `kDStream` encodes every conforming string deterministically via greedy
    longest-match against the fixed symbol table `syms` (`encodeGreedy`), two
    conforming strings are byte-equal if and only if their code streams are byte-equal,
    enabling zero-decode `memcmp` for `EQ`/`NE` predicates. -/
def DStream_GreedyCanonicalCodeEquality.Goal : Prop :=
  ∀ (syms : List (List UInt8)) (encodeGreedy : List UInt8 → List SymToken)
    (s1 s2 : List UInt8),
    (∀ s : List UInt8, decodeSymTokens syms (encodeGreedy s) = s) →
    (encodeGreedy s1 = encodeGreedy s2 ↔ s1 = s2)

/-- **Goal (`DStream_LengthByteCap`)**:
    Conforming `kDStream` records have code-stream length `clen ≤ 255` (stored in
    `u8 clen`), while strings requiring `> 255` codes are routed to the plain
    exception region (`onModel = false`). -/
def DStream_LengthByteCap.Goal : Prop :=
  ∀ (clen : Nat),
    clen ≤ 255 →
    (BitVec.ofNat 8 clen).toNat = clen

/-- **Goal (`DStream_NullAndExceptionMerge`)**:
    Merging code-domain `memcmp` results on conforming rows (`onModel`) with plain
    exception comparisons (`~~~onModel`) and applying `AndNotColumnNulls` matches
    row-wise 3VL `WHERE` semantics at every lane `i < 64`. -/
def DStream_NullAndExceptionMerge.Goal : Prop :=
  ∀ (pred : List UInt8 → Bool) (decStr excStr : Nat → List UInt8)
    (onModel nullMask : BitVec 64) (i : Nat),
    i < 64 →
    let val := fun j => if onModel.getLsbD j then decStr j else excStr j
    let merged := (mkMask64 (fun j => pred (decStr j)) &&& onModel) |||
                  (mkMask64 (fun j => pred (excStr j)) &&& ~~~onModel)
    (merged &&& ~~~nullMask).getLsbD i =
      (evalBytesPred3vl pred (if nullMask.getLsbD i then none else some (val i))).inWhere

-- ============================================================================
-- Multi-Type Varchar Arms (kPlain / kConst / kDict / kOpDict / kDictX on VARCHAR)
-- ============================================================================

/-- **Goal (`VarcharDict_OpDictLexRangeWindow`)**:
    For varchar `kOpDict` (lexicographically sorted string dictionary), any range
    predicate `lo ≤ s ≤ hi` lowers to a single contiguous code window `[loCode, hiCode)`
    on the integer code plane. -/
def VarcharDict_OpDictLexRangeWindow.Goal : Prop :=
  ∀ (dict : List String) (lo hi : String),
    (∀ i j : Nat, i < j → j < dict.length → dict[i]?.getD "" < dict[j]?.getD "") →
    ∃ loCode hiCode : Nat,
      loCode ≤ hiCode ∧ hiCode ≤ dict.length ∧
      ∀ c : Nat, c < dict.length →
        decide (lo ≤ dict[c]?.getD "" ∧ dict[c]?.getD "" ≤ hi) =
          decide (loCode ≤ c ∧ c < hiCode)

/-- **Goal (`VarcharDictX_FsstPoolLookupExact`)**:
    In varchar `kDictX` with `pool_scheme = 15` (`kFsst`), decoding the FSST pool
    once and indexing by the inner code region matches decoding each row's FSST
    token stream directly. -/
def VarcharDictX_FsstPoolLookupExact.Goal : Prop :=
  ∀ (syms : List (List UInt8)) (poolToks : List (List SymToken)) (codes : List Nat) (i : Nat),
    i < codes.length →
    (∀ c : Nat, c ∈ codes → c < poolToks.length) →
    let decodedPool := poolToks.map (decodeSymTokens syms)
    decodedPool[codes[i]?.getD 0]?.getD [] =
      decodeSymTokens syms (poolToks[codes[i]?.getD 0]?.getD [])

end TinylambOpt.ResearchGoals.PaxChunk.Schemes.Varchar

-- C++ references to this model or its proof.
-- table/pax_chunk/pax_chunk.hpp
-- table/pax_chunk/pax_chunk_codecs.cpp
-- table/pax_chunk/pax_chunk_scan.cpp
-- table/pax_chunk/pax_chunk_aggregate.cpp
