import TinylambOpt.JitSimd.IrTranslationValidation

/-!
Interface proofs connecting emitted LLVM fragments to the existing
structured filter validator. A decoder must reject unsupported instructions,
flags and memory effects. This model covers structured fragments before external LLVM optimization.
-/

namespace TinylambOpt.JitSimd.EmittedIrValidation

open IrTranslationValidation

/-- Accepted fragments have defined execution and the decoded observation,
including first error and read addresses. None denotes undefined execution. -/
def DecodeGoal {IR : Type} (decode : IR → Option (List Instr))
    (execute : IR → (Nat → Int) → Nat → Nat → List Int → Option Obs) : Prop :=
  ∀ ir prog lo hi base len mem xs,
    decode ir = some prog → check 64 lo hi base len prog = true →
    (∀ x ∈ xs, inSigned 64 x) → xs.length ≤ len →
    execute ir mem base len xs = some (interp 64 mem base len prog xs)

/-- Require acceptance of supported kernels to exclude a decoder rejecting everything. -/
def CoverageGoal {IR : Type} (emit : Int → Int → Nat → Nat → IR)
    (decode : IR → Option (List Instr)) : Prop :=
  ∀ lo hi base len, paramsOk 64 lo hi len →
    ∃ prog, decode (emit lo hi base len) = some prog ∧ check 64 lo hi base len prog = true

/-- The supported fragment has signed bounds and a masked read. Other IR is rejected. -/
inductive Fragment where
  | rangeLoad (lo hi : Int) (base : Nat)
  | unsupported

/-- Emit the structured instruction sequence, rejecting unknown operations. -/
def decode : Fragment → Option (List Instr)
  | .rangeLoad lo hi base => some (goodProg lo hi base)
  | .unsupported => none

/-- Direct range semantics, independent of wrapped subtraction in the decoder. -/
def execute (ir : Fragment) (mem : Nat → Int) (base len : Nat) (xs : List Int) :=
  match ir with
  | .rangeLoad lo hi addr => if addr = base then some (spec 64 lo hi base len mem xs) else none
  | .unsupported => none

/-- Acceptance fixes both constants and the address, so the existing validator applies. -/
theorem decodeSound : DecodeGoal decode execute := by
  intro ir prog lo hi base len mem xs hd hc hx _
  cases ir with
  | unsupported => contradiction
  | rangeLoad l h addr =>
    rw [ir_translation_validation_sound 64 (by decide) lo hi base len prog mem xs hx hc]
    simp [decode] at hd
    subst prog
    simp [check,goodProg] at hc
    obtain ⟨⟨rfl,rfl,rfl⟩,_⟩ := hc
    simp [execute]

/-- Every valid parameter tuple is accepted, with length supplied by the caller. -/
theorem coverage : CoverageGoal (fun l h b _ => .rangeLoad l h b) decode := by
  intro l h b n ok
  exact ⟨_,rfl,by simp [check,ok]⟩

end TinylambOpt.JitSimd.EmittedIrValidation
