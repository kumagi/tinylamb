import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_bd99602613
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures.RunTransitions

namespace V1
theorem run_nil : RunTransitions.measure [] = 0 := rfl

theorem run_singleton (a : Int) : RunTransitions.measure [a] = 0 := rfl

theorem run_cons (a : Int) (xs : Series) :
    RunTransitions.measure (a :: xs) = RunTransitions.measure xs +
      match xs.head? with
      | none => 0
      | some b => if a == b then 0 else 1 := by
  cases xs with
  | nil => simp [run_nil, run_singleton]
  | cons b bs =>
      simp only [RunTransitions.measure, adj, List.drop_one, List.tail_cons]
      rw [List.zip_cons_cons, List.countP_cons]
      by_cases h : a = b
      · subst b
        simp
      · simp [h, beq_iff_eq]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_bd99602613
