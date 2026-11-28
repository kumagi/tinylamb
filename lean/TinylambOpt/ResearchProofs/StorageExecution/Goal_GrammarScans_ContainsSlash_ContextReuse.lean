import TinylambOpt.ResearchProofs.SharedPairs.Pair_94ce283439
import TinylambOpt.ResearchProofs.SharedPairs.Pair_d8a12eec81
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans

/-!
A compressed string scan uses grammar or chunk summaries to evaluate string predicates
without always reconstructing the full value.

Proved

- `ContainsSlash.ContextReuse` — Substitute a different grammar with the same
  transition table inside a larger row.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_ContainsSlash_ContextReuse
open TinylambOpt.ResearchProofs.SharedPairs.Pair_94ce283439.V1 (applyT_compile_eq_foldl compile_length foldl_append_step foldl_flatten_replicate_add foldl_flatten_replicate_succ foldl_step_bounded power_length replicate_succ_append)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_d8a12eec81.V1 (StepBounded applyT_chain applyT_power_zero chain_length getD_range)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.ContainsSlash

/-! Truth check on small inputs.  Every scanned state respects the hypothesis
`q < reader.states`; phrase pairs with different compiled tables are filtered
out because they do not satisfy the premise. -/

private def samples : List Rope :=
  [ .lit [], .lit [47], .lit [65], .lit [47, 65], .lit [65, 47],
    .cat (.lit [47]) (.lit [65]), .cat (.lit [65]) (.lit [47]),
    .rep 0 (.lit [47]), .rep 2 (.lit [65]), .rep 3 (.lit [47]),
    .rep 2 (.lit []), .cat (.rep 2 (.lit [65, 66])) (.lit [47]) ]

private def check : Bool :=
  (List.range reader.states).all fun q =>
    samples.all fun a =>
      samples.all fun b =>
        samples.all fun x =>
          samples.all fun y =>
            compile reader x != compile reader y ||
              (expand (.cat a (.cat x b))).foldl reader.step q ==
                (expand (.cat a (.cat y b))).foldl reader.step q

#eval check

example : check := by native_decide

/-! ## Generic table / power correctness -/














/-! ## `ContainsSlash.reader` and context reuse -/

private theorem stepBounded : StepBounded reader := by
  intro q b hq
  simp only [reader] at hq ⊢
  split
  · omega
  · exact hq

theorem sound_ContextReuse : ContainsSlash.ContextReuse.Goal := by
  intro a b x y q hq hxy
  have hqa : (expand a).foldl reader.step q < reader.states := foldl_step_bounded stepBounded _ hq
  have hx := applyT_compile_eq_foldl stepBounded x hqa
  have hy := applyT_compile_eq_foldl stepBounded y hqa
  have hxy' : (expand x).foldl reader.step ((expand a).foldl reader.step q) =
      (expand y).foldl reader.step ((expand a).foldl reader.step q) := by
    rw [← hx, ← hy, hxy]
  simp [expand, hxy']

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_ContainsSlash_ContextReuse
