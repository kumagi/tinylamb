import Std

/-!
Shared sequence semantics for representative rows. Both the executor's
cursor and JIT replay must preserve the order of all logical duplicates.
-/

namespace TinylambOpt.Algebra.RunExpansion

/-- Logical sequence represented by an ordered batch with run lengths. -/
def expand {A : Type} (xs : List (A × Nat)) :=
  xs.flatMap fun p => List.replicate p.2 p.1

end TinylambOpt.Algebra.RunExpansion
