import Std

/-!
Signed-start 1-based ASCII `SUBSTR` O(1) byte-slice equivalence
(`SubstringView` defined in `expression/function_call_expression.cpp:5161`,
called by `expression/jit.cpp:177`; `expression/differential_test.cpp`
`SubstrAsciiUtf8AndEdgeCaseParity`).

Proves `sound` (`Goal`): on any all-ASCII byte sequence (`isAsciiStr bs = true`), direct
byte slicing (`fastAsciiSubstr`) with signed 1-based `start` (positive, `0`, negative,
clamped) and optional `len` (negative yielding error `none`) matches full UTF-8 code-point
slicing (`refSubstr` via `splitCodePoints`) byte-for-byte.
-/

namespace TinylambOpt.JitSimd.SubstrAsciiByteSliceEquiv

def isAsciiStr (bs : List UInt8) : Bool :=
  bs.all (fun b => decide (b.toNat < 128))

/-- Splits a byte stream at UTF-8 code-point start bytes (`(b & 0xC0) != 0x80`),
    matching `SubstringView` (`expression/function_call_expression.cpp:5161`,
    called by `expression/jit.cpp:177`). -/
def splitCodePoints (bs : List UInt8) : List (List UInt8) :=
  let rec finishCur (cur : List UInt8) (acc : List (List UInt8)) : List (List UInt8) :=
    if cur.isEmpty then acc else acc ++ [cur]
  let rec go (rest cur : List UInt8) (acc : List (List UInt8)) : List (List UInt8) :=
    match rest with
    | [] => finishCur cur acc
    | b :: bs' =>
        if (b &&& 0xC0) != 0x80 then
          go bs' [b] (finishCur cur acc)
        else
          go bs' (cur ++ [b]) acc
  go bs [] []

def refSubstr (bs : List UInt8) (start : Int) (optLen : Option Int) : Option (List UInt8) :=
  match optLen with
  | some l =>
      if l < 0 then none
      else if l == 0 then some []
      else
        let cps := splitCodePoints bs
        let n := Int.ofNat cps.length
        let raw :=
          if 0 < start then start - 1
          else if start < 0 then n + start
          else 0
        let actual := if raw < 0 then 0 else raw.toNat
        some (((cps.drop actual).take l.toNat).flatten)
  | none =>
      let cps := splitCodePoints bs
      let n := Int.ofNat cps.length
      let raw :=
        if 0 < start then start - 1
        else if start < 0 then n + start
        else 0
      let actual := if raw < 0 then 0 else raw.toNat
      some ((cps.drop actual).flatten)

def fastAsciiSubstr (bs : List UInt8) (start : Int) (optLen : Option Int) :
    Option (List UInt8) :=
  match optLen with
  | some l =>
      if l < 0 then none
      else if l == 0 then some []
      else
        let n := Int.ofNat bs.length
        let raw :=
          if 0 < start then start - 1
          else if start < 0 then n + start
          else 0
        let actual := if raw < 0 then 0 else raw.toNat
        some ((bs.drop actual).take l.toNat)
  | none =>
      let n := Int.ofNat bs.length
      let raw :=
        if 0 < start then start - 1
        else if start < 0 then n + start
        else 0
      let actual := if raw < 0 then 0 else raw.toNat
      some (bs.drop actual)

def Goal : Prop :=
  ∀ (bs : List UInt8) (start : Int) (optLen : Option Int),
    isAsciiStr bs = true →
    fastAsciiSubstr bs start optLen = refSubstr bs start optLen

/-- An ASCII byte is always a code-point start byte: `(b &&& 0xC0) != 0x80`. -/
private theorem ascii_start (b : UInt8) (h : b.toNat < 128) : ((b &&& 0xC0) != 0x80) = true := by
  have hne : (b &&& 0xC0) ≠ 0x80 := by
    intro hc
    have h1 : (b &&& 0xC0).toNat = (0x80 : UInt8).toNat := congrArg UInt8.toNat hc
    rw [UInt8.toNat_and] at h1
    have c0 : (0xC0 : UInt8).toNat = 192 := rfl
    have c1 : (0x80 : UInt8).toNat = 128 := rfl
    rw [c0, c1] at h1
    have hle : b.toNat &&& 192 ≤ b.toNat := Nat.and_le_left
    omega
  rw [bne_eq, Bool.not_eq_true']
  exact beq_eq_false_iff_ne.mpr hne

/-- On a list of start bytes, the code-point splitter emits one singleton per byte,
    flushing the current code point into the accumulator at the end. -/
private theorem go_ascii {bs : List UInt8} (h : ∀ b ∈ bs, ((b &&& 0xC0) != 0x80) = true) :
    ∀ (cur : List UInt8) (acc : List (List UInt8)),
      splitCodePoints.go bs cur acc =
        splitCodePoints.finishCur cur acc ++ bs.map (fun b => [b]) := by
  induction bs with
  | nil =>
      intro cur acc
      rw [List.map_nil, List.append_nil]
      rfl
  | cons b rest ih =>
      intro cur acc
      have hb : ((b &&& 0xC0) != 0x80) = true := h b (List.Mem.head rest)
      have hrest : ∀ x ∈ rest, ((x &&& 0xC0) != 0x80) = true :=
        fun x hx => h x (List.mem_cons_of_mem b hx)
      have hstep : splitCodePoints.go (b :: rest) cur acc =
          (if (b &&& 0xC0) != 0x80 then
              splitCodePoints.go rest [b] (splitCodePoints.finishCur cur acc)
            else
              splitCodePoints.go rest (cur ++ [b]) acc) := rfl
      rw [hstep, ite_eq_left hb, ih hrest [b] (splitCodePoints.finishCur cur acc)]
      have h1 : splitCodePoints.finishCur [b] (splitCodePoints.finishCur cur acc)
          = splitCodePoints.finishCur cur acc ++ [[b]] := rfl
      rw [h1, List.map_cons, List.append_assoc, List.singleton_append]

/-- On an all-ASCII input every byte is its own code point, so splitting yields
    exactly the singleton-per-byte list. -/
private theorem splitCodePoints_ascii {bs : List UInt8} (h : isAsciiStr bs = true) :
    splitCodePoints bs = bs.map (fun b => [b]) := by
  have hc : ∀ b ∈ bs, ((b &&& 0xC0) != 0x80) = true := fun b hb =>
    ascii_start b (of_decide_eq_true (List.all_eq_true.mp h b hb))
  show splitCodePoints.go bs [] [] = _
  rw [go_ascii hc]
  have h0 : splitCodePoints.finishCur ([] : List UInt8) ([] : List (List UInt8)) = [] := rfl
  rw [h0, List.nil_append]

private theorem flatten_map_single (l : List UInt8) : (l.map (fun b => [b])).flatten = l := by
  induction l with
  | nil => rfl
  | cons b t ih =>
      simp only [List.map_cons, List.flatten_cons, List.singleton_append, ih]

theorem sound : Goal := by
  intro bs start optLen h
  cases optLen with
  | none =>
      simp only [fastAsciiSubstr, refSubstr]
      rw [splitCodePoints_ascii h, List.length_map, ← List.map_drop, flatten_map_single]
  | some l =>
      simp only [fastAsciiSubstr, refSubstr]
      rw [splitCodePoints_ascii h, List.length_map, ← List.map_drop, ← List.map_take,
        flatten_map_single]

private def asciiHi : List UInt8 := [0x68, 0x65, 0x6C, 0x6C, 0x6F]
private def utf8EAcute : List UInt8 := [0xC3, 0xA9, 0x61]

example :
    fastAsciiSubstr asciiHi 0 (some 2) = refSubstr asciiHi 0 (some 2) ∧
    fastAsciiSubstr asciiHi (-2) none = refSubstr asciiHi (-2) none ∧
    fastAsciiSubstr asciiHi (-99) (some 3) = refSubstr asciiHi (-99) (some 3) ∧
    fastAsciiSubstr asciiHi 10 (some (-1)) = none := by
  decide

example :
    fastAsciiSubstr utf8EAcute 1 (some 1) = some [0xC3] ∧
    refSubstr utf8EAcute 1 (some 1) = some [0xC3, 0xA9] := by
  decide

end TinylambOpt.JitSimd.SubstrAsciiByteSliceEquiv
