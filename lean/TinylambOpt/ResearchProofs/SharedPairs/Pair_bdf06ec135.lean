import TinylambOpt.ResearchGoals.JitKernels.ExcursionGuards

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_bdf06ec135
open TinylambOpt.ResearchGoals.JitKernels.ExcursionGuards

namespace V1
theorem path_shift (u : Int) :
    ∀ (t : List Int), t.scanl (·+·) u = (path t).map (u + ·) := by
  intro t
  induction t generalizing u with
  | nil => simp [path]
  | cons c s ih =>
    simp only [List.scanl_cons, path, Int.zero_add, Int.add_zero, List.map_cons]
    rw [ih (u + c), ih c, List.map_map, List.cons.injEq]
    refine ⟨rfl, congrArg (fun h => List.map h (path s))
      (funext (fun x => by simp only [Function.comp_apply]; omega))⟩

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_bdf06ec135
