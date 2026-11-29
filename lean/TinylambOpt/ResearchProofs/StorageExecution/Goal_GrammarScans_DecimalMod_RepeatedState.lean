import TinylambOpt.ResearchProofs.SharedPairs.Pair_5aaa74aab9
import TinylambOpt.ResearchProofs.SharedPairs.Pair_22ce19ee70
import TinylambOpt.ResearchProofs.SharedPairs.Pair_b85c35b220
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
import TinylambOpt.ResearchProofs.SharedPairs.Sig_ca53d109f4

/-!
A compressed string scan uses grammar or chunk summaries to evaluate string predicates
without always reconstructing the full value.

Proved

- `DecimalMod.RepeatedState` — Exponentiation of the table skips arbitrarily long
  repeated strings.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_DecimalMod_RepeatedState
open TinylambOpt.ResearchProofs.SharedPairs.Sig_ca53d109f4.V1 (applyT_compile_eq_foldl compile_length foldl_append_step foldl_flatten_replicate_add foldl_flatten_replicate_succ foldl_step_bounded)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_5aaa74aab9.V1 (replicate_succ_last)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_22ce19ee70.V1 (stepBounded)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b85c35b220.V1 (applyT_chain applyT_power_zero chain_length getD_range power_length samples)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.DecimalMod

/-! Truth check on small inputs. Every `q` tested satisfies `q < reader.states`,
and the sample ropes exercise literals, concatenation, repetition, invalid
digits (which enter the sink state 7) and the empty phrase. -/


private def check : Bool :=
  samples.all fun x => (List.range 7).all fun n =>
    (List.range reader.states).all fun q =>
      applyT (power n (compile reader x)) q ==
        ((List.replicate n (expand x)).flatten).foldl reader.step q

#eval check

example : check := by native_decide

/-! ## Generic table / power correctness (self-contained) -/











/-! ## `DecimalMod.reader` specifics -/

/-! Every successor is either the sink 7 or a residue below 7; both are < 8. -/



private theorem applyT_power_eq_foldl_replicate (x : Rope) (n q : Nat) (hq : q < reader.states) :
    applyT (power n (compile reader x)) q =
      ((List.replicate n (expand x)).flatten).foldl reader.step q := by
  have h := applyT_compile_eq_foldl (.rep n x) hq
  simpa [compile, expand] using h

theorem sound_RepeatedState : DecimalMod.RepeatedState.Goal := by
  intro x n q hq
  exact applyT_power_eq_foldl_replicate x n q hq

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_DecimalMod_RepeatedState
