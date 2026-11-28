import TinylambOpt.ResearchProofs.SharedPairs.Pair_96ae14611c
import TinylambOpt.ResearchProofs.SharedPairs.Pair_d8a12eec81
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans

/-!
A compressed string scan uses grammar or chunk summaries to evaluate string predicates
without always reconstructing the full value.

Proved

- `EscapedTail.ContextReuse` — Substitute a different grammar with the same transition
  table inside a larger row.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_EscapedTail_ContextReuse
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96ae14611c.V1 (applyT_chain applyT_compile_eq_foldl compile_length foldl_append_step foldl_flatten_replicate_add foldl_flatten_replicate_succ foldl_step_bounded)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_d8a12eec81.V1 (StepBounded applyT_power_zero chain_length getD_range power_length)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.EscapedTail

/-! Truth check on small inputs.  Phrase pairs whose compiled tables differ are
filtered out because they do not satisfy the premise of `contextReuse`. -/

private def samples : List Rope :=
  [ .lit [], .lit [92], .lit [65], .lit [92, 65], .lit [65, 92], .lit [92, 92],
    .lit [65, 92, 92, 92], .cat (.lit [92]) (.lit [65]),
    .cat (.lit [65]) (.lit [92, 92]), .rep 0 (.lit [92]), .rep 2 (.lit [92]),
    .rep 3 (.lit [65, 92]), .rep 2 (.lit [92, 65]),
    .cat (.rep 2 (.lit [92, 66])) (.lit [92]) ]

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

/-! ## Generic transition-table facts (independent of the reader). -/













/-! ## `EscapedTail.reader` is closed on its two states, then context reuse. -/

private theorem stepBounded : StepBounded reader := by
  intro q b hq
  have hq' : q < 2 := by simpa [reader] using hq
  change (if b == 92 then 1 - q else 0) < 2
  split <;> omega

theorem sound_ContextReuse : EscapedTail.ContextReuse.Goal := by
  intro a b x y q hq hxy
  have hqa : (expand a).foldl reader.step q < reader.states :=
    foldl_step_bounded stepBounded (expand a) hq
  have hx := applyT_compile_eq_foldl stepBounded x hqa
  have hy := applyT_compile_eq_foldl stepBounded y hqa
  have hxy' : (expand x).foldl reader.step ((expand a).foldl reader.step q) =
      (expand y).foldl reader.step ((expand a).foldl reader.step q) := by
    rw [← hx, ← hy, hxy]
  simp [expand, hxy']

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_EscapedTail_ContextReuse
