import TinylambOpt.ResearchProofs.SharedPairs.Pair_b80e293046
import TinylambOpt.ResearchProofs.SharedPairs.Pair_693cc01c4e
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans

/-!
A compressed string scan uses grammar or chunk summaries to evaluate string predicates
without always reconstructing the full value.

Proved

- `DecimalMod.LeadingZero` — `∀ x, matched reader (.cat (.lit [48]) x) 0 = matched
  reader x 0`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_DecimalMod_LeadingZero
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b80e293046.V1 (gs_compile_apply gs_decimal_closed gs_flatten_replicate_add gs_foldl_closed gs_power_apply_of matched_fold)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_693cc01c4e.V1 (GsClosed gs_applyT_chain gs_compile_length gs_power_length samples)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.DecimalMod

/-! Small-input truth check.  A leading ASCII '0' leaves the initial residue
at 0, so prepending it cannot change the accepted state. -/


private def check : Bool :=
  samples.all fun x =>
    matched reader (.cat (.lit [48]) x) 0 = matched reader x 0

#eval check

example : check := by native_decide

/-! The compiled table agrees with direct folding for any reader whose step
function stays inside the state set; the decimal-modulo reader is closed. -/











theorem sound_LeadingZero : DecimalMod.LeadingZero.Goal := by
  intro x
  rw [matched_fold (.cat (.lit [48]) x) 0 (by native_decide),
    matched_fold x 0 (by native_decide)]
  simp [expand, List.foldl_append, reader]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_DecimalMod_LeadingZero
