import Std

/-!
# Flock v1 replay descriptors

The expected envelope is constructed from the pinned manifest and Prepare plan.
This model checks the actual byte codec, including tags, counts, little-endian
integers and complete consumption. Row bounds and ordering are checked against
the manifest before accepting a selection. Cryptographic verification, allocation
limits and authenticity of the supplied manifest are receiver responsibilities.
-/
namespace Flock.ReplayWire

abbrev Bytes := List UInt8

private def limit : Nat := 2^32

/-- Four little-endian octets encode a block number, row offset or count. -/
def u32 (n : Nat) : Bytes :=
  [n.toUInt8, (n / 256).toUInt8, (n / 65536).toUInt8, (n / 16777216).toUInt8]

def read32 : Bytes → Option (Nat × Bytes)
  | a :: b :: c :: d :: tail =>
    some (a.toNat + 256*b.toNat + 65536*c.toNat + 16777216*d.toNat, tail)
  | _ => none

private theorem word_roundtrip (n : Nat) (h : n < limit) (tail : Bytes) :
    read32 (u32 n ++ tail) = some (n, tail) := by
  simp [u32, read32, limit] at *
  omega

inductive Entry where
  | span (block lo hi : Nat)
  | selection (block : Nat) (offsets : List Nat)
  deriving DecidableEq, Repr

def entryBytes : Entry → Bytes
  | .span b lo hi => [0] ++ u32 b ++ u32 lo ++ u32 hi
  | .selection b xs => [1] ++ u32 b ++ u32 xs.length ++ xs.flatMap u32

/-- All fields are representable without truncating a natural number to u32. -/
def fits : Entry → Prop
  | .span b lo hi => b < limit ∧ lo < limit ∧ hi < limit
  | .selection b xs => b < limit ∧ xs.length < limit ∧ ∀ n ∈ xs, n < limit

def readMany {α : Type} (one : Bytes → Option (α × Bytes)) :
    Nat → Bytes → Option (List α × Bytes)
  | 0, bs => some ([], bs)
  | n+1, bs => do
    let (a, rest) ← one bs
    let (as, tail) ← readMany one n rest
    return (a :: as, tail)

private theorem many_roundtrip {α : Type} (put : α → Bytes)
    (get : Bytes → Option (α × Bytes)) (xs : List α)
    (h : ∀ a ∈ xs, ∀ t, get (put a ++ t) = some (a,t)) (t : Bytes) :
    readMany get xs.length (xs.flatMap put ++ t) = some (xs,t) := by
  induction xs with
  | nil => rfl
  | cons a xs ih =>
    simp [readMany, List.append_assoc, h a (by simp), ih (fun x hx => h x (by simp [hx]))]

def readEntry : Bytes → Option (Entry × Bytes)
  | [] => none
  | tag :: bs => do
    let (b, rest) ← read32 bs
    let (x, tail) ← read32 rest
    if tag == 0 then
      let (hi, rest') ← read32 tail
      return (.span b x hi, rest')
    else if tag == 1 then
      let (offsets, rest') ← readMany read32 x tail
      return (.selection b offsets, rest')
    else none

private theorem entry_roundtrip (e : Entry) (h : fits e) (t : Bytes) :
    readEntry (entryBytes e ++ t) = some (e,t) := by
  cases e with
  | span b lo hi =>
    obtain ⟨hb, hl, hh⟩ := h
    simp [entryBytes, readEntry, List.append_assoc, word_roundtrip _ hb,
      word_roundtrip _ hl, word_roundtrip _ hh]
  | selection b xs =>
    obtain ⟨hb, hl, hx⟩ := h
    simp [entryBytes, readEntry, List.append_assoc, word_roundtrip _ hb,
      word_roundtrip _ hl, many_roundtrip u32 read32 xs (fun x h' => word_roundtrip x (hx x h'))]

/-- The header binds the descriptor to its immutable manifest, plan and owner. -/
structure Context where
  manifest : Vector UInt8 32
  plan : Vector UInt8 32
  owner1 : Bool

def header (ctx : Context) : Bytes :=
  [0x46,0x52,0x44,0x01] ++ ctx.manifest.toList ++ ctx.plan.toList ++
    [if ctx.owner1 then 1 else 0]

def encode (ctx : Context) (es : List Entry) : Bytes :=
  header ctx ++ u32 es.length ++ es.flatMap entryBytes

def positions (es : List Entry) : List (Nat × Nat) :=
  es.flatMap fun
    | .span b lo hi => (List.range' lo (hi-lo)).map (b, ·)
    | .selection b xs => xs.map (b, ·)

/-- The simple specification expands ranges. A bounded streaming receiver can
    establish the same local and cross-entry ordering before expanding them. -/
def wellFormed (sizes : List Nat) (es : List Entry) : Bool :=
  es.all (fun
    | .span b lo hi => (sizes[b]?).any (fun rows => lo < hi && hi <= rows)
    | .selection b xs => !xs.isEmpty && (sizes[b]?).any (fun rows => xs.all (· < rows))) &&
  (let ps := positions es
   (ps.zip ps.tail).all fun (p,q) => decide (p.1 < q.1 ∨ (p.1 = q.1 ∧ p.2 < q.2)))

def decode (ctx : Context) (sizes : List Nat) (bs : Bytes) : Option (List Entry) := do
  if bs.take (header ctx).length != header ctx then none else
    let (n, rest) ← read32 (bs.drop (header ctx).length)
    let (es, tail) ← readMany readEntry n rest
    if tail.isEmpty && wellFormed sizes es then some es else none

/-- Every representable, well-formed mixed descriptor decodes to its original
    entries. Counts determine frame boundaries even across mixed entry types. -/
theorem decode_encode (ctx : Context) (sizes : List Nat) (es : List Entry)
    (countFits : es.length < 2^32) (fieldsFit : ∀ e ∈ es, fits e)
    (valid : wellFormed sizes es = true) : decode ctx sizes (encode ctx es) = some es := by
  have h := many_roundtrip entryBytes readEntry es (fun e he => entry_roundtrip e (fieldsFit e he)) []
  simp only [List.append_nil] at h
  simp [encode, decode, List.append_assoc, word_roundtrip es.length countFits, h, valid]

/-- Decoding an accepted encoding preserves the ordered physical occurrences
    compared by W0, with no sorting, deduplication or loss across a split. -/
theorem positions_roundtrip (ctx : Context) (sizes : List Nat) (es : List Entry)
    (hc : es.length < 2^32) (hf : ∀ e ∈ es, fits e) (hv : wellFormed sizes es = true) :
    (decode ctx sizes (encode ctx es)).map positions = some (positions es) := by
  rw [decode_encode ctx sizes es hc hf hv]
  rfl

/-- The two mixed payloads printed in flock.md, including the entry counts. -/
private def samplePayload (owner1 : Bool) : Bytes :=
  if owner1 then
    [2,0,0,0, 1,1,0,0,0,2,0,0,0,0,0,0,0,2,0,0,0,
     0,1,0,0,0,4,0,0,0,7,0,0,0]
  else
    [2,0,0,0, 0,0,0,0,0,1,0,0,0,4,0,0,0,
     1,0,0,0,0,2,0,0,0,6,0,0,0,9,0,0,0]

private def sampleCtx (owner1 : Bool) : Context :=
  ⟨Vector.replicate 32 0xaa, Vector.replicate 32 0xbb, owner1⟩

example : (decode (sampleCtx false) [10,7]
    (header (sampleCtx false) ++ samplePayload false)).map positions =
    some [(0,1),(0,2),(0,3),(0,6),(0,9)] := by decide

example : (decode (sampleCtx true) [10,7]
    (header (sampleCtx true) ++ samplePayload true)).map positions =
    some [(1,0),(1,2),(1,4),(1,5),(1,6)] := by decide

example : decode (sampleCtx false) [10,7]
    (encode (sampleCtx false) [.span 0 1 4, .selection 0 [3,9]]) = none := by decide

end Flock.ReplayWire
