import TinylambOpt.ResearchProofs.SharedPairs.Pair_5aaa74aab9
import TinylambOpt.ResearchProofs.SharedPairs.Pair_706ad708f5
import TinylambOpt.ResearchProofs.SharedPairs.Pair_7801350258
import TinylambOpt.ResearchProofs.SharedPairs.Pair_b85c35b220
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
import TinylambOpt.ResearchProofs.SharedPairs.Sig_86a261695e

/-!
A compressed string scan uses grammar or chunk summaries to evaluate string predicates
without always reconstructing the full value.

Proved

- `PercentEscape.RepeatedState` — Exponentiation of the table skips arbitrarily long
  repeated strings.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_PercentEscape_RepeatedState
open TinylambOpt.ResearchProofs.SharedPairs.Sig_86a261695e.V1 (applyT_compile_eq_foldl applyT_power_eq_foldl_replicate compile_length foldl_append_step foldl_flatten_replicate_add foldl_flatten_replicate_succ foldl_step_bounded)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_5aaa74aab9.V1 (replicate_succ_last)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_706ad708f5.V1 (samples)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_7801350258.V1 (stepBounded)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b85c35b220.V1 (applyT_chain applyT_power_zero chain_length getD_range power_length)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.PercentEscape

/-! Truth check on small inputs. Every tested `q` satisfies `q < reader.states`
and the samples cover literals, concatenation, repetition, the empty phrase,
percent signs, hex digits and non-hex bytes. -/


private def check : Bool :=
  samples.all fun x => (List.range 7).all fun n =>
    (List.range reader.states).all fun q =>
      applyT (power n (compile reader x)) q ==
        ((List.replicate n (expand x)).flatten).foldl reader.step q

#eval check

example : check := by native_decide

/-! ## Generic table / power correctness (self-contained) -/











/-! ## `PercentEscape.reader` specifics -/

/-! The step function always stays inside the four-state dictionary: a `%`
yields state 1, a hex digit advances 1 -> 2 -> 3 and otherwise resets to 0,
and any other byte resets to 0. -/




theorem sound_RepeatedState : PercentEscape.RepeatedState.Goal := by
  intro x n q hq
  exact applyT_power_eq_foldl_replicate x n q hq

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_PercentEscape_RepeatedState
