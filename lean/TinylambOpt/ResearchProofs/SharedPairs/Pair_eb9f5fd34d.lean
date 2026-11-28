import TinylambOpt.ResearchGoals.Atlas.PlanSearch

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_eb9f5fd34d
open TinylambOpt.ResearchGoals.Atlas.PlanSearch
open TinylambOpt.ResearchGoals.Atlas.PlanSearch.ParallelCuts

namespace V1
def step (cap : Nat) (s : Nat × Nat) (w : Nat) : Nat × Nat :=
  if s.2 + w ≤ cap then (s.1, s.2 + w) else (s.1 + 1, w)

def inv (g a : Nat × Nat) : Prop :=
  g.1 ≤ a.1 ∧ (g.1 = a.1 → g.2 ≤ a.2)

theorem fold_shift (cap : Nat) (xs : List Nat) (c s : Nat) :
    (xs.foldl (step cap) (c + 1, s)).1 = (xs.foldl (step cap) (c, s)).1 + 1 ∧
    (xs.foldl (step cap) (c + 1, s)).2 = (xs.foldl (step cap) (c, s)).2 := by
  induction xs generalizing c s with
  | nil => simp
  | cons w ws ih =>
      by_cases h : s + w ≤ cap
      · simpa [step, h] using ih c (s + w)
      · simpa [step, h, Nat.add_assoc] using ih (c + 1) w

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_eb9f5fd34d
