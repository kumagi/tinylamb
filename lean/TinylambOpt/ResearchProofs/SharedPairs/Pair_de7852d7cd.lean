import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_de7852d7cd
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

namespace V1
def tieCount (x : Series) : Nat :=
  (pairs x).countP (fun p => p.1 == p.2)

theorem countP_map_comp {α β : Type} (P : β → Bool) (g : α → β) (xs : List α) :
    (xs.map g).countP P = xs.countP (fun x => P (g x)) := by
  induction xs with
  | nil => rfl
  | cons x xs ih =>
      by_cases h : P (g x) = true <;> simp [h, ih]

theorem beq_comm_int (a b : Int) : (a == b) = (b == a) := by
  apply Bool.eq_iff_iff.mpr
  simpa only [beq_iff_eq] using eq_comm

theorem countP_eq_count_comm (x : Series) (a : Int) :
    x.countP (fun b => a == b) = x.count a := by
  rw [List.count_eq_countP]
  congr 1
  funext b
  exact beq_comm_int a b

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_de7852d7cd
