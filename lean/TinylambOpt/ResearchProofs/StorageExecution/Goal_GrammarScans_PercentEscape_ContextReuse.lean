import TinylambOpt.ResearchProofs.SharedPairs.Pair_94ce283439
import TinylambOpt.ResearchProofs.SharedPairs.Pair_d8a12eec81
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans

/-!
A compressed string scan uses grammar or chunk summaries to evaluate string predicates
without always reconstructing the full value.

Proved

- `PercentEscape.ContextReuse` — Substitute a different grammar with the same
  transition table inside a larger row.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_PercentEscape_ContextReuse
open TinylambOpt.ResearchProofs.SharedPairs.Pair_94ce283439.V1 (applyT_compile_eq_foldl compile_length foldl_append_step foldl_flatten_replicate_add foldl_flatten_replicate_succ foldl_step_bounded power_length replicate_succ_append)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_d8a12eec81.V1 (StepBounded applyT_chain applyT_power_zero chain_length getD_range)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.PercentEscape

/-! Truth check on small inputs.  Every scanned state respects the hypothesis
`q < reader.states`; phrase pairs with different compiled tables are filtered
out because they do not satisfy the premise. -/

private def samples : List Rope :=
  [ .lit [], .lit [37], .lit [48], .lit [65], .lit [37, 52], .lit [37, 52, 70],
    .lit [37, 103], .lit [37, 52, 103], .lit [52, 70, 37],
    .cat (.lit [37]) (.lit [52, 70]), .cat (.lit [37, 52]) (.lit [70]),
    .rep 0 (.lit [37, 52]), .rep 2 (.lit [37, 52]), .rep 3 (.lit [37]),
    .rep 2 (.lit []), .cat (.rep 2 (.lit [37, 52, 70])) (.lit [48]) ]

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














/-! ## `PercentEscape.reader` and context reuse -/

private theorem stepBounded : StepBounded reader := by
  intro q b hq
  simp only [reader] at hq ⊢
  by_cases h37 : b == 37
  · simp [h37]
  · simp [h37]
    split
    · split
      · rename_i hqcond
        have hq12 : q = 1 ∨ q = 2 := by simpa using hqcond
        rcases hq12 with rfl | rfl <;> simp
      · simp
    · simp

theorem sound_ContextReuse : PercentEscape.ContextReuse.Goal := by
  intro a b x y q hq hxy
  have hqa : (expand a).foldl reader.step q < reader.states := foldl_step_bounded stepBounded _ hq
  have hx := applyT_compile_eq_foldl stepBounded x hqa
  have hy := applyT_compile_eq_foldl stepBounded y hqa
  have hxy' : (expand x).foldl reader.step ((expand a).foldl reader.step q) =
      (expand y).foldl reader.step ((expand a).foldl reader.step q) := by
    rw [← hx, ← hy, hxy]
  simp [expand, hxy']

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_PercentEscape_ContextReuse
