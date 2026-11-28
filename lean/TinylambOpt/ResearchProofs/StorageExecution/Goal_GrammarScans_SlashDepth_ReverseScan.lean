import TinylambOpt.ResearchProofs.SharedPairs.Pair_d828475ead
import TinylambOpt.ResearchProofs.SharedPairs.Pair_693cc01c4e
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans

/-!
A compressed string scan uses grammar or chunk summaries to evaluate string predicates
without always reconstructing the full value.

Proved

- `SlashDepth.ReverseScan` — Build the reverse scan from reversed children for suffix
  inspection.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_SlashDepth_ReverseScan
open TinylambOpt.ResearchProofs.SharedPairs.Pair_d828475ead.V1 (gs_compile_apply gs_compile_bound gs_flatten_replicate_add gs_foldl_closed gs_power_apply_of gs_reverseScan_of_closed)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_693cc01c4e.V1 (GsClosed gs_applyT_chain gs_chain_bound gs_compile_length gs_expand_reverse gs_length_expand gs_power_length gs_sum_replicate_nat)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.SlashDepth

/-! Small-input truth check: the reversed rope's compiled table agrees with
folding the byte-wise reverse of the expansion, for all three valid states. -/
private def samples : List Rope :=
  [ .lit [], .lit [47], .lit [65], .lit [47, 47], .lit [65, 47],
    .cat (.lit [47]) (.lit [65]), .cat (.lit [65]) (.lit [47]),
    .cat (.lit [47, 66]) (.cat (.lit [65]) (.lit [47])),
    .rep 0 (.lit [47]), .rep 3 (.lit [47]), .rep 2 (.lit [65]),
    .rep 2 (.lit []), .rep 2 (.lit [47, 65, 47]),
    .rep 3 (.cat (.lit [47]) (.rep 2 (.lit [65, 47]))),
    .cat (.rep 3 (.lit [65])) (.rep 2 (.lit [47])) ]

private def check : Bool :=
  samples.all fun x => (List.range 3).all fun q =>
    matched reader (reverse x) q == reader.accept ((expand x).reverse.foldl reader.step q)

#eval check

example : check := by native_decide















private theorem gs_slash_closed : GsClosed reader := by
  intro q b hq
  dsimp [reader] at hq ⊢
  split <;> omega

theorem sound_ReverseScan :
    TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.SlashDepth.ReverseScan.Goal :=
  gs_reverseScan_of_closed reader gs_slash_closed

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_SlashDepth_ReverseScan
