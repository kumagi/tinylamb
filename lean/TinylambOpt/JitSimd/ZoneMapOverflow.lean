import TinylambOpt.JitSimd.BranchlessJitCodegen

/-!
ProveOverflowFree joins nullable ranges at forward edges. The arithmetic
transfer lemmas live in BranchlessJitCodegen. Bounds must describe the actual
chunk and constants must come from the current execution binding.
-/

namespace TinylambOpt.JitSimd.ZoneMapOverflow

/-- No interval means there is no non-NULL payload. -/
structure Slot where
  nullable : Bool
  bounds : Option (Int × Int)

/-- Concretization of a nullable abstract stack slot. -/
def covers (s : Slot) : Option Int → Prop
  | none => s.nullable = true
  | some x => ∃ l h, s.bounds = some (l,h) ∧ l ≤ x ∧ x ≤ h

/-- Abstract join used at a control-flow merge. -/
def merge (a b : Slot) : Slot :=
  ⟨a.nullable || b.nullable, match a.bounds, b.bounds with
    | none, x | x, none => x
    | some (l,h), some (m,n) => some (min l m, max h n)⟩

/-- Both incoming concrete values remain covered, including NULL-only paths. -/
def MergeGoal : Prop :=
  ∀ a b v, covers a v ∨ covers b v → covers (merge a b) v

/-- A bit-packed code and its base induce safe bounds even at width zero. -/
def PackedGoal : Prop :=
  ∀ (base : Int) (width code : Nat), width < 63 → code < 2^width →
    InI64 base → InI64 (base + 2^width - 1) →
    InI64 (base + code) ∧ covers ⟨false, some (base, base + 2^width - 1)⟩ (some (base + code))

/-- Truncating signed remainder has the dividend's sign when nonzero. -/
def ModGoal : Prop :=
  ∀ (x d lo hi bound : Int), lo ≤ x → x ≤ hi → d ≠ 0 → d.natAbs ≤ bound →
    (if lo < 0 then 1-bound else 0) ≤ x.tmod d ∧
    x.tmod d ≤ (if hi > 0 then bound-1 else 0)

/-- The full successful analysis must justify the unchecked variant for every
covered row, with the same non-overflow errors and short-circuit behavior. -/
def UncheckedGoal {Program Result : Type}
    (proveFree : Program → List Int → List Slot → Bool)
    (eval : Bool → Program → List Int → List (Option Int) → Result) : Prop :=
  ∀ p constants (slots : List Slot) (row : List (Option Int)), proveFree p constants slots = true →
    slots.length = row.length → (∀ pair ∈ slots.zip row, covers pair.1 pair.2) →
    eval false p constants row = eval true p constants row

/-- Union of nullable bounds contains every incoming value. -/
theorem mergeSound : MergeGoal := by
  rintro ⟨na,(_|⟨al,ah⟩)⟩ ⟨nb,(_|⟨bl,bh⟩)⟩ (_|x) <;>
    simp [covers,merge] <;> grind

/-- Widen the code bound before adding the base. -/
theorem packed : PackedGoal := by
  intro base width code _ hc hb hh
  have h : (code : Int) < 2^width := by exact_mod_cast hc
  unfold InI64 at *
  exact ⟨by omega, _, _, rfl, by omega, by omega⟩

/-- Truncating division keeps the sign of the dividend in the remainder. -/
theorem modBound : ModGoal := by
  intro x d lo hi bound hl hh hd hb
  have h := Nat.mod_lt x.natAbs (show d.natAbs > 0 by omega)
  rw [← Int.natAbs_tmod] at h
  have pos := Int.tmod_nonneg (a := x) d
  have neg := Int.tmod_nonneg (a := -x) d
  rw [Int.neg_tmod] at neg
  constructor <;> split <;> omega

/-- Each abstract primitive supplies a local safety certificate for its interval
transfer. It must preserve ordinary errors and NULLs in both modes. -/
structure Primitive where
  transfer : Slot → Option Slot
  apply : Bool → Option Int → Except Nat (Option Int)
  sound : ∀ a b x, transfer a = some b → covers a x →
    apply false x = apply true x ∧ ∀ y, apply true x = .ok y → covers b y

/-- A program reads a bound constant or column and composes certified primitives.
Branches short circuit and join their abstract outputs. -/
inductive Program where
  | input (i : Nat)
  | constant (i : Nat)
  | op (f : Primitive) (p : Program)
  | branch (test left right : Program)

/-- An out-of-bounds binding or unproved operation rejects the unchecked variant. -/
def analyze (cs : List Int) (slots : List Slot) : Program → Option Slot
  | .input i => slots[i]?
  | .constant i => cs[i]?.map fun x => ⟨false,some (x,x)⟩
  | .op f p => (analyze cs slots p).bind f.transfer
  | .branch t l r => do
    let _ ← analyze cs slots t
    return merge (← analyze cs slots l) (← analyze cs slots r)

/-- Select just the active branch. NULL and integer zero select the alternate. -/
def evaluate (checked : Bool) (cs : List Int) (row : List (Option Int)) :
    Program → Except Nat (Option Int)
  | .input i => .ok row[i]?.join
  | .constant i => .ok cs[i]?
  | .op f p => (evaluate checked cs row p).bind (f.apply checked)
  | .branch t l r => do
    let v ← evaluate checked cs row t
    if v.getD 0 != 0 then evaluate checked cs row l else evaluate checked cs row r

/-- Induction yields both mode agreement and an output invariant for the next use. -/
private theorem simulation (cs : List Int) (slots : List Slot) (row : List (Option Int))
    (len : slots.length = row.length) (h : ∀ pair ∈ slots.zip row, covers pair.1 pair.2)
    (p : Program) (s : Slot) (ok : analyze cs slots p = some s) :
    evaluate false cs row p = evaluate true cs row p ∧
      ∀ y, evaluate true cs row p = .ok y → covers s y := by
  induction p generalizing s with
  | input i =>
    simp only [analyze] at ok
    have hi := List.getElem?_eq_some_iff.mp ok
    obtain ⟨hi,rfl⟩ := hi
    have hj : i < row.length := by omega
    have hz := List.getElem_mem (l := slots.zip row) (n := i) (by simp; omega)
    simp only [List.getElem_zip] at hz
    simpa [evaluate,List.getElem?_eq_getElem hj] using h _ hz
  | constant i =>
    simp only [analyze] at ok
    cases he : cs[i]? <;> simp [he] at ok
    subst s
    simp [evaluate,he,covers]
    exact ⟨_,_,⟨rfl,rfl⟩,Int.le_refl _,Int.le_refl _⟩
  | op f p ih =>
    simp only [analyze, Option.bind_eq_some_iff] at ok
    obtain ⟨a,ha,hf⟩ := ok
    obtain ⟨eq,inside⟩ := ih a ha
    simp only [evaluate, eq]
    cases he : evaluate true cs row p with
    | error => simp [Except.bind]
    | ok x => exact f.sound a s x hf (inside x he)
  | branch t l r it il ir =>
    simp [analyze,Option.bind_eq_some_iff] at ok
    obtain ⟨⟨a,ha⟩,b,hb,c,hc,rfl⟩ := ok
    simp only [evaluate, (it a ha).1, (il b hb).1, (ir c hc).1]
    cases he : evaluate true cs row t with
    | error => simp [Bind.bind,Except.bind]
    | ok x =>
      simp only [Bind.bind,Except.bind]
      split
      · exact ⟨trivial,fun y hy => mergeSound _ _ _ (.inl ((il b hb).2 y hy))⟩
      · exact ⟨trivial,fun y hy => mergeSound _ _ _ (.inr ((ir c hc).2 y hy))⟩

/-- A successful full analysis permits dropping checked arithmetic. -/
theorem unchecked : UncheckedGoal (fun p cs ss => (analyze cs ss p).isSome)
    (fun mode p cs row => evaluate mode cs row p) := by
  intro p cs ss row ok len h
  obtain ⟨s,hs⟩ := Option.isSome_iff_exists.mp ok
  exact (simulation cs ss row len h p s hs).1

end TinylambOpt.JitSimd.ZoneMapOverflow
