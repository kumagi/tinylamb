import TinylambOpt.ResearchProofs.SharedPairs.Pair_6cfb5e36c2
import TinylambOpt.ResearchProofs.SharedPairs.Pair_40216103d8
import TinylambOpt.ResearchGoals.StorageExecution.DerivedZones

/-!
Scan pruning can exploit derived bounds only when every matching row remains covered by
the block summary.

Proved

- `Manhattan.SkipRange` — Drop a whole page for a range test, preserving empty and NULL
  pages.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_DerivedZones_Manhattan_SkipRange
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6cfb5e36c2.V1 (skipRange_of_sound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_40216103d8.V1 (soundManhattan)

open TinylambOpt.ResearchGoals.StorageExecution.DerivedZones
open TinylambOpt.ResearchGoals.StorageExecution.DerivedZones.Manhattan

/-! Truth check on a small grid: every pair of valid bounds with lo <= hi <= 5
and every t, x, y in 0..5 satisfying the hypotheses must land in the
certificate. -/
private def smallBounds : List Bounds :=
  (List.range 6).flatMap fun lo =>
    ((List.range 6).filter (fun hi => decide (lo ≤ hi))).map fun hi => ⟨lo, hi⟩

private def soundCounterexamples : List (Bounds × Bounds × Nat × Nat × Nat) :=
  smallBounds.flatMap fun a =>
  smallBounds.flatMap fun b =>
  (List.range 6).flatMap fun t =>
  (List.range 6).flatMap fun x =>
  (List.range 6).filterMap fun y =>
    if decide (a.lo ≤ x ∧ x ≤ a.hi ∧ b.lo ≤ y ∧ y ≤ b.hi ∧
        ¬ ((kernel.bounds t a b).lo ≤ kernel.score t (x, y) ∧
           kernel.score t (x, y) ≤ (kernel.bounds t a b).hi)) then
      some (a, b, t, x, y)
    else none

#eval soundCounterexamples.length



theorem sound_SkipRange : Manhattan.SkipRange.Goal :=
  skipRange_of_sound soundManhattan

#guard allows (kernel.bounds 5 ⟨3, 7⟩ ⟨4, 8⟩) 6 7 == false
#guard selected kernel 5 [some (3, 7), none, some (7, 3)] 6 7 == []

end TinylambOpt.ResearchProofs.StorageExecution.Goal_DerivedZones_Manhattan_SkipRange
