import TinylambOpt.ResearchProofs.SharedPairs.Pair_96ae14611c
import TinylambOpt.ResearchProofs.SharedPairs.Pair_d8a12eec81
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans

/-!
A compressed string scan uses grammar or chunk summaries to evaluate string predicates
without always reconstructing the full value.

Proved

- `AsciiOnly.ContextReuse` — Substitute a different grammar with the same transition
  table inside a larger row.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_AsciiOnly_ContextReuse
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96ae14611c.V1 (applyT_chain applyT_compile_eq_foldl compile_length foldl_append_step foldl_flatten_replicate_add foldl_flatten_replicate_succ foldl_step_bounded)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_d8a12eec81.V1 (StepBounded applyT_power_zero chain_length getD_range power_length)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.AsciiOnly

/-! Truth check on small inputs.  Every scanned state satisfies `q < reader.states`;
pairs of phrases with different compiled tables are filtered out because they do
not satisfy the premise. -/

private def samples : List Rope :=
  [ .lit [], .lit [65], .lit [200], .lit [65, 200], .lit [200, 65],
    .cat (.lit [65]) (.lit [200]), .cat (.lit [200]) (.lit [65]),
    .rep 0 (.lit [200]), .rep 2 (.lit [65]), .rep 3 (.lit []),
    .rep 2 (.lit [65, 200]), .cat (.rep 2 (.lit [65])) (.lit [200]) ]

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













/-! ## `AsciiOnly.reader` and context reuse -/

private theorem stepBounded : StepBounded reader := by
  intro q b hq
  have hq' : q < 2 := by simpa [reader] using hq
  by_cases h : b < 128
  · simpa [reader, h] using hq'
  · simp [reader, h]

theorem sound_ContextReuse : AsciiOnly.ContextReuse.Goal := by
  intro a b x y q hq hxy
  have hqa : (expand a).foldl reader.step q < reader.states := foldl_step_bounded stepBounded (expand a) hq
  have hx := applyT_compile_eq_foldl stepBounded x hqa
  have hy := applyT_compile_eq_foldl stepBounded y hqa
  have hxy' : (expand x).foldl reader.step ((expand a).foldl reader.step q) =
      (expand y).foldl reader.step ((expand a).foldl reader.step q) := by
    rw [← hx, ← hy, hxy]
  simp [expand, hxy']

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_AsciiOnly_ContextReuse
