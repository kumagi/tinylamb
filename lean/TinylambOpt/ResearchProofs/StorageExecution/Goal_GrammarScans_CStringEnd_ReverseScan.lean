import TinylambOpt.ResearchProofs.SharedPairs.Pair_d828475ead
import TinylambOpt.ResearchProofs.SharedPairs.Pair_693cc01c4e
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans

/-!
A compressed string scan uses grammar or chunk summaries to evaluate string predicates
without always reconstructing the full value.

Proved

- `CStringEnd.ReverseScan` — Build the reverse scan from reversed children for suffix
  inspection.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_CStringEnd_ReverseScan
open TinylambOpt.ResearchProofs.SharedPairs.Pair_d828475ead.V1 (gs_compile_apply gs_compile_bound gs_flatten_replicate_add gs_foldl_closed gs_power_apply_of gs_reverseScan_of_closed)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_693cc01c4e.V1 (GsClosed gs_applyT_chain gs_chain_bound gs_compile_length gs_expand_reverse gs_length_expand gs_power_length gs_sum_replicate_nat)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.CStringEnd

/-! Small-input truth check: the reversed rope's compiled table agrees with
folding the byte-wise reverse of the expansion, for all three states. -/
private def samples : List Rope :=
  [ .lit [], .lit [0], .lit [65], .lit [0, 65], .lit [65, 0],
    .cat (.lit [65]) (.lit [0]), .cat (.lit [0]) (.lit [65]),
    .cat (.lit [65, 66]) (.cat (.lit [0]) (.lit [67])),
    .rep 0 (.lit [0]), .rep 3 (.lit [65]), .rep 2 (.lit [0]),
    .rep 2 (.lit []), .rep 2 (.lit [65, 0, 66]),
    .rep 3 (.cat (.lit [65]) (.rep 2 (.lit [0, 66]))),
    .cat (.rep 3 (.lit [66])) (.rep 2 (.lit [0])) ]

private def check : Bool :=
  samples.all fun x => (List.range 3).all fun q =>
    matched reader (reverse x) q == reader.accept ((expand x).reverse.foldl reader.step q)

#eval check

example : check := by native_decide















private theorem gs_cstring_closed : GsClosed reader := by
  intro q b hq
  dsimp [reader]
  split
  · split <;> omega
  · omega

theorem sound_ReverseScan : CStringEnd.ReverseScan.Goal :=
  gs_reverseScan_of_closed reader gs_cstring_closed

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_CStringEnd_ReverseScan
