import TinylambOpt.ResearchProofs.SharedPairs.Pair_f196123f20
import TinylambOpt.ResearchProofs.SharedPairs.Pair_f5f00ef88c
import TinylambOpt.ResearchProofs.SharedPairs.Pair_d85e4cdf5f
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans

/-!
A compressed string scan uses grammar or chunk summaries to evaluate string predicates
without always reconstructing the full value.

Proved

- `AsciiOnly.RepeatedState` — Exponentiation of the table skips arbitrarily long
  repeated strings.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_AsciiOnly_RepeatedState
open TinylambOpt.ResearchProofs.SharedPairs.Pair_f196123f20.V1 (bad_append bad_flatten_replicate compile_table exists_or_bad step_fold)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_f5f00ef88c.V1 (samples)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_d85e4cdf5f.V1 (power_const power_id)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.AsciiOnly

/-! Small-input truth check: literals, concatenation, and repetition, for both
    states and several period counts. -/

private def check : Bool :=
  samples.all fun x => (List.range 7).all fun n => (List.range 2).all fun q =>
    applyT (power n (compile reader x)) q ==
      ((List.replicate n (expand x)).flatten).foldl reader.step q

#eval check

example : check := by native_decide

/-! The reader is "sticky": after a non-ASCII byte the state is 1 forever,
    otherwise the incoming state is preserved. -/




/-! The two transition tables a phrase can compile to. -/



theorem sound_RepeatedState : AsciiOnly.RepeatedState.Goal := by
  intro x n q hq
  have hq' : q < 2 := by simpa [reader] using hq
  have hq01 : q = 0 ∨ q = 1 := by omega
  rcases hq01 with rfl | rfl <;>
    by_cases hs : ∃ b ∈ expand x, 128 ≤ b <;>
      by_cases hn : n = 0 <;>
        simp [applyT, compile_table, step_fold, power_const, power_id, hs, hn]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_AsciiOnly_RepeatedState
