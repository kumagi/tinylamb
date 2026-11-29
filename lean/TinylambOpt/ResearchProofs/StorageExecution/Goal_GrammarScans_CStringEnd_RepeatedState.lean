import TinylambOpt.ResearchProofs.SharedPairs.Pair_5aaa74aab9
import TinylambOpt.ResearchProofs.SharedPairs.Pair_0a41a92565
import TinylambOpt.ResearchProofs.SharedPairs.Pair_d8a12eec81
import TinylambOpt.ResearchProofs.SharedPairs.Pair_b85c35b220
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
import TinylambOpt.ResearchProofs.SharedPairs.Sig_93d392ecc2

/-!
A compressed string scan uses grammar or chunk summaries to evaluate string predicates
without always reconstructing the full value.

Proved

- `CStringEnd.RepeatedState` — Exponentiation of the table skips arbitrarily long
  repeated strings.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_CStringEnd_RepeatedState
open TinylambOpt.ResearchProofs.SharedPairs.Sig_93d392ecc2.V1 (applyT_compile_eq_foldl compile_length foldl_append_step foldl_flatten_replicate_add foldl_flatten_replicate_succ foldl_step_bounded)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_5aaa74aab9.V1 (applyT_chain replicate_succ_last)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0a41a92565.V1 (stepBounded)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_d8a12eec81.V1 (power_length)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b85c35b220.V3 (samples)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b85c35b220.V1 (applyT_power_zero chain_length getD_range)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.CStringEnd

/-! Truth check on small inputs.  Every `q` tested satisfies `q < reader.states`,
and the sample ropes exercise literals, concatenation and repetition
(including an empty phrase and a repeated phrase). -/


private def check : Bool :=
  samples.all fun x => (List.range 7).all fun n =>
    (List.range reader.states).all fun q =>
      applyT (power n (compile reader x)) q ==
        ((List.replicate n (expand x)).flatten).foldl reader.step q

#eval check

example : check := by native_decide

/-! ## Generic table / power correctness (self-contained) -/











/-! ## `CStringEnd.reader` specifics -/




private theorem applyT_power_eq_foldl_replicate (x : Rope) (n q : Nat) (hq : q < reader.states) :
    applyT (power n (compile reader x)) q =
      ((List.replicate n (expand x)).flatten).foldl reader.step q := by
  have h := applyT_compile_eq_foldl (.rep n x) hq
  simpa [compile, expand] using h

theorem sound_RepeatedState : CStringEnd.RepeatedState.Goal := by
  intro x n q hq
  exact applyT_power_eq_foldl_replicate x n q hq

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_CStringEnd_RepeatedState
