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

- `CStringEnd.DictionaryMask` — Cache acceptance once per phrase; a missing local
  dictionary code is rejected.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_CStringEnd_DictionaryMask
open TinylambOpt.ResearchProofs.SharedPairs.Sig_93d392ecc2.V1 (applyT_compile_eq_foldl compile_length foldl_append_step foldl_flatten_replicate_add foldl_flatten_replicate_succ foldl_step_bounded)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_5aaa74aab9.V1 (applyT_chain replicate_succ_last)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0a41a92565.V1 (stepBounded)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_d8a12eec81.V1 (power_length)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b85c35b220.V3 (samples)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b85c35b220.V1 (applyT_power_zero chain_length getD_range sampleIds)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.CStringEnd

/-! Truth check on small dictionaries. Every scanned state satisfies the
hypothesis `q < reader.states`; `sampleIds` also contains out-of-range codes
to exercise the `getD false` path. -/



private def check : Bool :=
  (List.range reader.states).all fun q =>
    rows reader samples sampleIds q =
      sampleIds.map (fun i =>
        (samples[i]?.map (fun x => reader.accept ((expand x).foldl reader.step q))).getD false)

#eval check

example : check := by native_decide

/-! ## Generic table / power correctness (self-contained) -/











/-! ## `CStringEnd.reader` specifics -/




theorem sound_DictionaryMask : CStringEnd.DictionaryMask.Goal := by
  intro d ids q hq
  unfold rows matched
  apply List.map_congr_left
  intro i hi
  simp only [List.getElem?_map]
  cases hd : d[i]? with
  | none => rfl
  | some x => simp [hd, applyT_compile_eq_foldl x hq]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_CStringEnd_DictionaryMask
