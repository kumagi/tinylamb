import Std

/-!
# NULL-pattern partitioned anti-join index for tuple `NOT IN`

Models `WHERE (x, y) NOT IN (...)` with three-valued SQL row comparison: a
component inequality decides `FALSE` for row equality even when the other
component is `NULL` (`UNKNOWN`), and only `TRUE` survives `WHERE`.

Proves that lowering the anti-filter to presence probes partitioned by the
`NULL` pattern (`keep (build rs) q`) is exact against the full-scan reference
`whereRef q rs`.

C++ counterpart: `executor/detail/engine_decisions.hpp`.
-/

namespace TinylambOpt.Execution.TupleAntiIndex

abbrev Val := Option Nat
abbrev Key := Val × Val

def differs : Val → Val → Bool
  | some a, some b => a != b
  | _, _ => false

def whereRef (q : Key) (rs : List Key) : Bool :=
  rs.all fun r => differs q.1 r.1 || differs q.2 r.2

structure Index where
  nonempty : Bool
  bothNull : Bool
  leftOnly : List Nat
  rightOnly : List Nat
  complete : List (Nat × Nat)
  lefts : List Nat
  rights : List Nat
  missingLeft : Bool
  missingRight : Bool

def build (rs : List Key) : Index :=
  ⟨!rs.isEmpty, rs.contains (none, none),
   (rs.filter (·.2.isNone)).filterMap Prod.fst,
   (rs.filter (·.1.isNone)).filterMap Prod.snd,
   rs.filterMap (fun (a, b) => do return (← a, ← b)),
   rs.filterMap Prod.fst, rs.filterMap Prod.snd,
   rs.any (·.1.isNone), rs.any (·.2.isNone)⟩

def keep (h : Index) : Key → Bool
  | (none, none) => !h.nonempty
  | (some a, none) => !h.missingLeft && !h.lefts.contains a
  | (none, some b) => !h.missingRight && !h.rights.contains b
  | (some a, some b) =>
    !h.bothNull && !h.leftOnly.contains a && !h.rightOnly.contains b && !h.complete.contains (a, b)

/-- Lower the filter to presence probes partitioned by NULL pattern. The
    lists specify lookup contents; an implementation can use exact hash sets. -/
def Goal : Prop := ∀ rs q, keep (build rs) q = whereRef q rs

example : keep (build [(some 2, none)]) (some 1, some 3) = true := by decide
example : keep (build [(some 1, none)]) (some 1, some 3) = false := by decide

private theorem beq_not_eq (a b : Nat) : (!(a == b)) = (a != b) := rfl

private theorem not_decide_eq (a b : Nat) : (!(decide (a = b))) = (a != b) := by
  by_cases h : a == b
  · have hab : a = b := beq_iff_eq.mp h
    simp [hab]
  · have hab : a ≠ b := beq_eq_false_iff_ne.mp (by simpa using h)
    simp [hab]

private theorem pair_ne (a b c d : Nat) : (!((a, b) == (c, d))) = (a != c || b != d) := by
  cases h : (a, b) == (c, d) <;> cases hac : a == c <;> cases hbd : b == d <;>
    simp_all [beq_iff_eq, beq_eq_false_iff_ne]

theorem sound : Goal := by
  intro rs q
  rcases q with ⟨q1, q2⟩
  cases q1 <;> cases q2 <;> induction rs with
  | nil => simp [keep, whereRef, build, differs]
  | cons r rs ih =>
    rcases r with ⟨r1, r2⟩
    cases r1 <;> cases r2 <;>
      simp [keep, whereRef, build, differs, beq_not_eq, not_decide_eq, pair_ne] at ih ⊢ <;>
      rw [← ih] <;> ac_rfl

end TinylambOpt.Execution.TupleAntiIndex
