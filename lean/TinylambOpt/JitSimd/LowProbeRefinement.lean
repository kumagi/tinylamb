import Std

/-!
CodegenBuilder::EmitProbe specializes linear probing for words, group IDs, packed keys and
byte slices. Equality refers to canonicalized SQL keys under the bound collation.
-/

namespace TinylambOpt.JitSimd.LowProbeRefinement

/-- Packed NULL fields do not inspect payload bytes. -/
def packedEqual {A : Type} [BEq A] (x y : Bool × A) :=
  x.1 == y.1 && (x.1 || x.2 == y.2)

/-- Decode validity before interpreting a word or a byte slice. -/
def decode {A : Type} (x : Bool × A) := if x.1 then none else some x.2

/-- Matching every packed component is equivalent to comparing decoded tuples. -/
def PackedGoal : Prop :=
  ∀ (A : Type) [BEq A] [LawfulBEq A] (xs ys : List (Bool × A)),
    (xs.length = ys.length ∧ (xs.zipWith packedEqual ys).all id = true) ↔
      xs.map decode = ys.map decode

/-- Slice comparison uses only bytes inside the arena. Empty keys issue no reads. -/
def BytesGoal : Prop :=
  ∀ (arena key : List UInt8) (off len : Nat), off + len ≤ arena.length →
    ((arena.drop off).take len = key ↔
      key.length = len ∧ ∀ i < len, arena[off+i]? = key[i]?)

/-- Bit masking visits the same bucket as modular arithmetic. -/
def MaskGoal : Prop :=
  ∀ (hash k : Nat), hash &&& (2^k - 1) = hash % (2^k)

/-- Group lookup walks at most one table cycle. A missing entry stops probing. -/
def probe {A : Type} (table : Nat → Option A) (eq : A → Bool)
    (start size : Nat) :=
  ((List.range size).map fun i => (start+i) % size).find? fun j =>
    match table j with
    | none => true
    | some a => eq a

/-- Neither hash collisions nor indirect group storage change the stopping bucket. -/
def LookupGoal : Prop :=
  ∀ (A : Type) [DecidableEq A] (table : Nat → Option Nat) (keys : Nat → A)
    (hash : A → Nat) (needle : A) (size : Nat),
    probe table (fun i => hash (keys i) == hash needle && keys i == needle)
      (hash needle) size =
    probe (fun j => (table j).map keys) (· == needle) (hash needle) size

/-- Matching NULL components ignores their garbage payloads. -/
theorem packed : PackedGoal := by
  intro A inst law xs ys
  induction xs generalizing ys with
  | nil => cases ys <;> simp
  | cons x xs ih =>
    cases ys with
    | nil => simp
    | cons y ys =>
      rw [List.map_cons, List.map_cons, List.cons.injEq, ← ih]
      rcases x with ⟨(_|_),a⟩ <;> rcases y with ⟨(_|_),b⟩ <;>
        simp [List.zipWith, packedEqual, decode, and_left_comm]

/-- Equal slices are characterized by length and in-bounds byte observations. -/
theorem bytes : BytesGoal := by
  intro arena key off len h
  have size : ((arena.drop off).take len).length = len := by
    simp only [List.length_take, List.length_drop]; omega
  constructor
  · rintro rfl
    exact ⟨size, fun i hi => by simp [hi]⟩
  · rintro ⟨hk,eq⟩
    apply List.ext_getElem?
    intro i
    by_cases hi : i < len
    · simpa [List.getElem?_take,hi] using eq i hi
    · rw [List.getElem?_eq_none (by omega), List.getElem?_eq_none (by omega)]

/-- Masking computes the remainder for power-of-two capacities. -/
theorem mask : MaskGoal := Nat.and_two_pow_sub_one_eq_mod

/-- Key equality implies hash equality, even for a noninjective hash. -/
theorem lookup : LookupGoal := by
  intro A inst table keys hash needle size
  unfold probe
  congr 1
  funext j
  cases ht : table j with
  | none => simp [ht]
  | some i =>
    by_cases h : keys i = needle <;> simp [h,ht,beq_iff_eq]

end TinylambOpt.JitSimd.LowProbeRefinement
